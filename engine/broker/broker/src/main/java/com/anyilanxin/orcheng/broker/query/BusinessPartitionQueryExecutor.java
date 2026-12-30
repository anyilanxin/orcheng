/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.broker.query;

import com.anyilanxin.orcheng.broker.business.ClusterBusinessService;
import com.anyilanxin.orcheng.broker.business.raft.BusinessPartitionService;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.BusinessTransitionContent;
import com.anyilanxin.orcheng.engine.query.PartitionedQueryExecutor;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryFactory;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

/**
 * 业务分区查询执行面（broker 侧实现引擎查询的 {@link PartitionedQueryExecutor}）：解耦出分区 Transition Actor， 在受限只读线程池上并发执行
 * RocksDB 查询，避免慢扫描阻塞 Raft 角色切换。
 *
 * <p><b>线程与一致性</b>：每分区维护按工厂身份换代的 {@link BusinessRepository} 对象池（避免多线程共享可变复用缓冲），
 * 并在工厂切换时以读写锁隔离；跨活跃/归档列族的 RocksDB Snapshot 一致视图需在 {@code business-store} 暴露快照 SPI 后接入。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BusinessPartitionQueryExecutor
    implements PartitionedQueryExecutor, AutoCloseable {

  private static final int MAX_READ_THREADS =
      Math.max(4, Runtime.getRuntime().availableProcessors());
  private static final int MAX_READ_QUEUE = 256;

  private final ClusterBusinessService clusterBusinessService;
  private final ExecutorService readExecutor;
  private volatile boolean closed;

  /** 分区仓储池（按分区 id 与工厂身份换代） */
  private final Map<Integer, PartitionRepositoryPool> repositoryPools = new ConcurrentHashMap<>();

  public BusinessPartitionQueryExecutor(final ClusterBusinessService clusterBusinessService) {
    this.clusterBusinessService = clusterBusinessService;
    final AtomicInteger threadSeq = new AtomicInteger();
    this.readExecutor =
        new ThreadPoolExecutor(
            2,
            MAX_READ_THREADS,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(MAX_READ_QUEUE),
            runnable -> {
              final Thread thread =
                  new Thread(runnable, "business-query-reader-" + threadSeq.incrementAndGet());
              thread.setDaemon(true);
              return thread;
            },
            new ThreadPoolExecutor.AbortPolicy());
  }

  @Override
  public <R> CompletableFuture<R> onPartition(
      final int partitionId, final Function<BusinessRepository, R> reader) {
    if (closed) {
      throw new IllegalStateException("查询执行器已关闭");
    }
    if (partitionId <= 0) {
      throw new IllegalArgumentException("partitionId 必须显式指定(>0): " + partitionId);
    }
    final BusinessPartitionService partition = clusterBusinessService.getRaftPartition(partitionId);
    if (partition == null) {
      throw new IllegalStateException("分区不归本节点持有: " + partitionId);
    }
    final var transition = partition.context().getPartitionTransition();
    if (transition == null) {
      throw new IllegalStateException("分区尚未完成启动: " + partitionId);
    }
    final BusinessTransitionContent content = transition.content();
    final CompletableFuture<R> result = new CompletableFuture<>();
    try {
      readExecutor.execute(() -> {
        try {
          if (closed) {
            throw new IllegalStateException("查询执行器已关闭");
          }
          final BusinessRepositoryFactory factory = content.getRepositoryFactory();
          if (factory == null) {
            throw new IllegalStateException("分区库未打开(非活跃): " + partitionId);
          }
          final PartitionRepositoryPool pool =
              repositoryPools.computeIfAbsent(partitionId, k -> new PartitionRepositoryPool());
          result.complete(pool.withRepository(content, factory, reader));
        } catch (final Throwable t) {
          result.completeExceptionally(t);
        }
      });
    } catch (final RuntimeException rejected) {
      result.completeExceptionally(rejected);
    }
    return result;
  }

  /** 分区切入 INACTIVE 或关库前调用：获取该分区池的写锁等待全部在途只读查询退出， 清空池化仓储实例并失效当前工厂，彻底阻断关库期 JNI UAF。 */
  public void drainAndInvalidatePartition(final int partitionId) {
    final PartitionRepositoryPool pool = repositoryPools.get(partitionId);
    if (pool != null) {
      pool.drainAndInvalidate();
    }
  }

  /** 停机关闭只读查询线程池并排空所有分区池，防止线程泄漏与关库期并发访问。 */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    readExecutor.shutdown();
    try {
      if (!readExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
        readExecutor.shutdownNow();
      }
    } catch (final InterruptedException e) {
      readExecutor.shutdownNow();
      Thread.currentThread().interrupt();
    } finally {
      for (final PartitionRepositoryPool pool : repositoryPools.values()) {
        pool.drainAndInvalidate();
      }
      repositoryPools.clear();
    }
  }

  boolean isExecutorShutdown() {
    return readExecutor.isShutdown();
  }

  /** 分区级仓储实例池：工厂变更或分区下线时以写锁排空，读请求持有读锁并复查当前活跃工厂后借还独立仓储实例。 */
  private static final class PartitionRepositoryPool {
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private volatile BusinessRepositoryFactory currentFactory;
    private final ConcurrentLinkedQueue<BusinessRepository> idle = new ConcurrentLinkedQueue<>();

    <R> R withRepository(
        final BusinessTransitionContent content,
        final BusinessRepositoryFactory factory,
        final Function<BusinessRepository, R> reader) {
      if (currentFactory != factory) {
        lock.writeLock().lock();
        try {
          if (content.getRepositoryFactory() != factory) {
            throw new IllegalStateException("分区库已切换或关闭，请重试查询");
          }
          if (currentFactory != factory) {
            idle.clear();
            currentFactory = factory;
          }
        } finally {
          lock.writeLock().unlock();
        }
      }
      lock.readLock().lock();
      try {
        if (currentFactory != factory || content.getRepositoryFactory() != factory) {
          throw new IllegalStateException("分区库已切换或关闭，请重试查询");
        }
        BusinessRepository repository = idle.poll();
        if (repository == null) {
          repository = factory.create();
        }
        try {
          return reader.apply(repository);
        } finally {
          if (currentFactory == factory && content.getRepositoryFactory() == factory) {
            idle.offer(repository);
          }
        }
      } finally {
        lock.readLock().unlock();
      }
    }

    void drainAndInvalidate() {
      lock.writeLock().lock();
      try {
        currentFactory = null;
        idle.clear();
      } finally {
        lock.writeLock().unlock();
      }
    }
  }
}
