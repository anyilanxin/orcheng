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
package com.anyilanxin.orcheng.cluster.cluster.disk;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 磁盘目录监控组件（broker 级公共组件）：监听器上报数据目录，本组件统一周期统计目录占用空间（du 语义）并检测目录消失。
 *
 * <p><b>上报式注册</b>：{@link DiskSpaceUsageListener} 实现方（raft 分区等）随自身生命周期注册/注销；
 * 组件收集全部监听目录，后台单线程按周期逐目录执行「存在性检测 + 目录树求和」——递归求和只在后台线程发生 （大目录不可放进读路径），结果写缓存并暴露为 micrometer gauge
 * （{@link DiskDirectoryMetricsDoc#DIRECTORY_BYTES}，读缓存值不触发递归）。
 *
 * <p><b>目录消失即退出</b>：任一监听目录不再存在（被外部删除）→ ERROR 日志 + 触发退出动作（生产装配为 {@code ProcessExitWatchdog} 退出码
 * 158，快速失败让副本接管）；目录不可读（权限/IO 错误）≠ 被删除， 只记 WARN 不停机。退出动作幂等守卫，只触发一次。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class DiskDirectoryMonitor implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(DiskDirectoryMonitor.class);

  private final MeterRegistry meterRegistry;
  private final Duration interval;
  private final Runnable exitAction;
  private final long minProcessingFreeBytes;
  private final ConcurrentMap<DiskSpaceUsageListener, Entry> entries = new ConcurrentHashMap<>();
  private final AtomicBoolean exitTriggered = new AtomicBoolean();
  private final AtomicBoolean started = new AtomicBoolean();
  private volatile boolean closed;
  private ScheduledExecutorService scheduler;

  public DiskDirectoryMonitor(
      final MeterRegistry meterRegistry, final Duration interval, final Runnable exitAction) {
    this(meterRegistry, interval, exitAction, 0L);
  }

  public DiskDirectoryMonitor(
      final MeterRegistry meterRegistry,
      final Duration interval,
      final Runnable exitAction,
      final long minProcessingFreeBytes) {
    this.meterRegistry = meterRegistry;
    this.interval = interval;
    this.exitAction = exitAction;
    this.minProcessingFreeBytes = Math.max(0L, minProcessingFreeBytes);
  }

  /** 启动后台周期（首轮立即执行一次）；注册可先于启动发生 */
  public synchronized void start() {
    if (!started.compareAndSet(false, true)) {
      return;
    }
    scheduler =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              final var thread = new Thread(runnable, "disk-directory-monitor");
              thread.setDaemon(true);
              return thread;
            });
    scheduler.scheduleWithFixedDelay(this::sweep, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    LOG.info("磁盘目录监控组件已启动: interval={}ms, directories={}", interval.toMillis(), entries.size());
  }

  /** 上报监听目录；重复注册同一 listener 幂等 */
  public void register(final DiskSpaceUsageListener listener) {
    entries.computeIfAbsent(
        listener,
        l -> {
          final Path directory = l.monitoredDirectory();
          final var created =
              new Entry(directory, l.directoryKind(), l.monitoredPartitionId(), meterRegistry);
          LOG.info(
              "磁盘目录已纳入监控: kind={}, partition={}, path={}",
              created.kind(),
              created.partitionId(),
              directory);
          return created;
        });
  }

  /** 注销监听目录并移除对应 gauge；分区合法删除自身目录前必须先调用 */
  public void unregister(final DiskSpaceUsageListener listener) {
    final var entry = entries.remove(listener);
    if (entry != null) {
      entry.markUnregistered();
      meterRegistry.remove(entry.meterId());
      LOG.info(
          "磁盘目录已解除监控: kind={}, partition={}, path={}",
          entry.kind(),
          entry.partitionId(),
          entry.directory());
    }
  }

  /** 当前全部监听目录的最后已知占用（按路径排序稳定输出；当前监控快照直读 MeterRegistry gauge，此方法供本地诊断与测试） */
  public List<DiskDirectoryInfo> snapshot() {
    return entries.values().stream()
        .map(
            entry ->
                new DiskDirectoryInfo(
                    entry.directory(), entry.kind(), entry.partitionId(), entry.bytes().get()))
        .sorted(Comparator.comparing(DiskDirectoryInfo::directory))
        .toList();
  }

  private void sweep() {
    if (closed) {
      return;
    }
    for (final var mapEntry : entries.entrySet()) {
      final DiskSpaceUsageListener listener = mapEntry.getKey();
      final Entry entry = mapEntry.getValue();
      if (closed || entry.isUnregistered()) {
        continue;
      }
      final Path directory = entry.directory();
      try {
        if (!Files.exists(directory)) {
          // 复查关闭/注销标志：unregister 先置位再删目录，避免合法缩容或停机窗口误判外部删除
          if (closed || entry.isUnregistered()) {
            continue;
          }
          if (!entry.hasBeenMeasured()) {
            // 分区目录随分区启动才落盘, 注册早于目录创建: 从未统计过说明目录还没建, 不算被外部删除
            LOG.debug("监听目录尚未落盘, 本轮跳过: path={}", directory);
            continue;
          }
          if (exitTriggered.compareAndSet(false, true)) {
            LOG.error(
                "监听目录已消失（疑似被外部删除）, 节点退出: kind={}, partition={}, path={}, lastKnownBytes={}",
                entry.kind(),
                entry.partitionId(),
                directory,
                entry.bytes().get());
            exitAction.run();
          }
          return;
        }
        final long bytes = directorySize(directory);
        if (!closed && !entry.isUnregistered()) {
          entry.bytes().set(bytes);
          entry.markMeasured();
          if (minProcessingFreeBytes > 0) {
            final long usable = Files.getFileStore(directory).getUsableSpace();
            if (usable < minProcessingFreeBytes && entry.markDiskUnavailable()) {
              LOG.warn(
                  "磁盘可用空间低于处理水位阈值, 通知停止接收命令: path={}, usableBytes={}, thresholdBytes={}",
                  directory,
                  usable,
                  minProcessingFreeBytes);
              listener.onDiskSpaceNotAvailable();
            } else if (usable >= minProcessingFreeBytes && entry.markDiskAvailable()) {
              LOG.info(
                  "磁盘可用空间恢复至处理水位阈值以上, 通知恢复接收命令: path={}, usableBytes={}, thresholdBytes={}",
                  directory,
                  usable,
                  minProcessingFreeBytes);
              listener.onDiskSpaceAvailable();
            }
          }
        }
      } catch (final IOException | RuntimeException error) {
        // 不可读/并发变动 ≠ 被删除: 保留上次统计值, 不触发退出, 且不让调度线程因未捕获异常永久停摆
        LOG.warn("目录占用统计失败（保留上次值）: path={}, error={}", directory, error.toString());
      }
    }
  }

  /** 目录树递归求和（不跟随符号链接）；子条目级读取/消失错误跳过该条目，根目录不可读时抛出 */
  static long directorySize(final Path directory) throws IOException {
    final var total = new AtomicLong();
    Files.walkFileTree(
        directory,
        new SimpleFileVisitor<>() {
          @Override
          public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) {
            if (attrs.isRegularFile()) {
              total.addAndGet(attrs.size());
            }
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFileFailed(final Path file, final IOException exc)
              throws IOException {
            if (file.equals(directory)) {
              throw exc;
            }
            LOG.debug("跳过无法读取的路径: path={}, error={}", file, exc.toString());
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult postVisitDirectory(final Path dir, final IOException exc)
              throws IOException {
            if (exc != null) {
              if (dir.equals(directory)) {
                throw exc;
              }
              LOG.debug("跳过读取异常的子目录: path={}, error={}", dir, exc.toString());
            }
            return FileVisitResult.CONTINUE;
          }
        });
    return total.get();
  }

  @Override
  public synchronized void close() {
    closed = true;
    if (scheduler != null) {
      scheduler.shutdownNow();
      scheduler = null;
    }
    for (final var entry : entries.values()) {
      entry.markUnregistered();
      meterRegistry.remove(entry.meterId());
    }
    entries.clear();
  }

  /** 单个监听目录的监控状态（gauge 载体 + 快照元素） */
  private static final class Entry {

    private final Path directory;
    private final String kind;
    private final int partitionId;
    private final AtomicLong bytes = new AtomicLong();
    private final AtomicBoolean measured = new AtomicBoolean();
    private final AtomicBoolean diskSpaceAvailable = new AtomicBoolean(true);
    private volatile boolean unregistered;
    private final io.micrometer.core.instrument.Meter.Id meterId;

    Entry(
        final Path directory,
        final String kind,
        final int partitionId,
        final MeterRegistry meterRegistry) {
      this.directory = directory;
      this.kind = kind;
      this.partitionId = partitionId;
      final var tags =
          Tags.of(
              Tag.of("kind", kind),
              Tag.of("partition", String.valueOf(partitionId)),
              Tag.of("path", directory.toString()));
      final Gauge gauge =
          Gauge.builder(
                  DiskDirectoryMetricsDoc.DIRECTORY_BYTES.getName(), bytes, AtomicLong::doubleValue)
              .tags(tags)
              .description(DiskDirectoryMetricsDoc.DIRECTORY_BYTES.getDescription())
              .register(meterRegistry);
      this.meterId = gauge.getId();
    }

    Path directory() {
      return directory;
    }

    String kind() {
      return kind;
    }

    int partitionId() {
      return partitionId;
    }

    AtomicLong bytes() {
      return bytes;
    }

    /** 首次成功统计后置位；未置位前目录不存在只算还没落盘 */
    void markMeasured() {
      measured.set(true);
    }

    boolean hasBeenMeasured() {
      return measured.get();
    }

    void markUnregistered() {
      unregistered = true;
    }

    boolean isUnregistered() {
      return unregistered;
    }

    boolean markDiskUnavailable() {
      return diskSpaceAvailable.compareAndSet(true, false);
    }

    boolean markDiskAvailable() {
      return diskSpaceAvailable.compareAndSet(false, true);
    }

    io.micrometer.core.instrument.Meter.Id meterId() {
      return meterId;
    }
  }
}
