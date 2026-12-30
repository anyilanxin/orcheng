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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.eventlog.impl.flow;

import com.anyilanxin.orcheng.eventlog.CommitAwaitable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 有序提交位置门：按目标 position 有序组织的等待者表；提交水位推进一步、目标 ≤ 水位的等待者前缀批量触发（登记序）。
 * 取消是标志位懒清理（触发/清扫时跳过），不做物理摘链——等待者量小且生命周期短，标志位判读比摘链便宜。
 *
 * <p>线程契约：{@link #await} 任意线程（注册后双检水位防与推进竞态丢触发）；{@link #advance} 存储回调线程（提交序串行）； 注册动作在
 * <b>触发它的线程</b>上执行（注册时已达水位＝注册方线程，水位推进＝存储回调线程），动作必须轻——重活回自己的执行器。
 *
 * <p>水位语义：等待 {@code lastCommittedPosition >= position}。烧毁区间形成 position 跳跃时，水位以成功批终点单调推进， 落在 gap
 * 内的目标位置随水位越过而触发（该位置之后的日志已提交）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class OrderedCommitGate {

  private static final Logger LOG = LoggerFactory.getLogger(OrderedCommitGate.class);

  private final AtomicLong committedWatermark;
  private final ConcurrentSkipListMap<Long, ConcurrentLinkedQueue<Waiter>> waiters =
      new ConcurrentSkipListMap<>();
  private volatile boolean closed;

  OrderedCommitGate(final AtomicLong committedWatermark) {
    this.committedWatermark = committedWatermark;
  }

  /** 注册等待：目标已提交则注册方线程立即触发（至多一次） */
  CommitAwaitable await(final long position, final Runnable action) {
    if (closed) {
      throw new IllegalStateException("commit gate already closed");
    }
    final Waiter waiter = new Waiter(action);
    if (position > committedWatermark.get()) {
      final var queue = waiters.computeIfAbsent(position, key -> new ConcurrentLinkedQueue<>());
      queue.add(waiter);
      if (closed) {
        queue.remove(waiter);
        if (queue.isEmpty()) {
          waiters.remove(position, queue);
        }
        throw new IllegalStateException("commit gate already closed");
      }
      // 双检：注册与推进竞态时推进侧可能已越过（跳表快照迭代看不见刚加入的注册），注册侧自查补触发并清理残留
      if (position <= committedWatermark.get()) {
        queue.remove(waiter);
        if (queue.isEmpty()) {
          waiters.remove(position, queue);
        }
        waiter.tryRun();
      }
      return waiter;
    }
    waiter.tryRun();
    return waiter;
  }

  /** 提交水位推进（存储回调线程，提交序调用）：触发目标 ≤ 水位的全部等待者，单回调异常不阻断后续等待者 */
  void advance(final long committedPosition) {
    if (waiters.isEmpty()) {
      return;
    }
    final var snapshot = waiters.headMap(committedPosition, true);
    for (final var entry : snapshot.entrySet()) {
      final var queue = entry.getValue();
      Waiter waiter;
      while ((waiter = queue.poll()) != null) {
        try {
          waiter.tryRun();
        } catch (final RuntimeException e) {
          LOG.error("提交等待回调执行异常 [position: {}]", entry.getKey(), e);
        }
      }
      waiters.remove(entry.getKey(), queue);
    }
  }

  /** 关闭：未触发的等待者全部作废（动作永不执行），新注册拒绝 */
  void close() {
    closed = true;
    for (final var queue : waiters.values()) {
      for (final Waiter waiter : queue) {
        waiter.abort();
      }
    }
    waiters.clear();
  }

  /** 单个等待者：触发恰好一次或零次（取消/作废后零次），同步块保证 tryRun 与 cancel 的互斥判定 */
  private static final class Waiter implements CommitAwaitable {

    private Runnable action;
    private boolean done;
    private boolean aborted;

    Waiter(final Runnable action) {
      this.action = action;
    }

    void tryRun() {
      final Runnable toRun;
      synchronized (this) {
        if (done || aborted) {
          return;
        }
        done = true;
        toRun = action;
        action = null;
      }
      toRun.run();
    }

    void abort() {
      synchronized (this) {
        aborted = true;
        action = null;
      }
    }

    @Override
    public boolean cancel() {
      synchronized (this) {
        if (done || aborted) {
          return false;
        }
        aborted = true;
        action = null;
        return true;
      }
    }
  }
}
