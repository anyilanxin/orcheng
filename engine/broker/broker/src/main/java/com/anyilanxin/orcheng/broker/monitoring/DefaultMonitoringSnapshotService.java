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
package com.anyilanxin.orcheng.broker.monitoring;

import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.cluster.monitoring.MonitoringSnapshotService;
import com.anyilanxin.orcheng.cluster.cluster.monitoring.MonitoringSnapshotVo;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import tools.jackson.databind.ObjectMapper;

/**
 * 节点监控快照实现：进程内直读 MeterRegistry + 内存环形缓冲，零外部系统（装配在 broker 进程，指标真身在 broker）。
 *
 * <p><b>读时采样</b>：无后台采样线程，快照被请求（本进程直读或远端单播）时才采样（距上次不足采样间隔直接返回现有窗口），
 * 无人观看零成本，窗口只在被观察时滚动。速率类指标由相邻两次采样的原始值差分得出（按每条时间线自己的采样间隔精确计算）， 均值/命中率在采样时算好，消费方只画点。
 *
 * <p><b>跨节点</b>：{@link #register()} 以 {@link MonitoringSnapshotService#SUBJECT} 注册集群消息 reply 处理器
 * （先例：gateway-load-query），任意成员可单播拉取本节点完整窗口；网关侧 Web 控制台为消费方 （同进程内嵌网关形态直读本 bean，独立网关形态经集群消息拉取
 * broker）。
 *
 * <p>窗口为进程内存活数据：重启清空、不持久化。meter 缺失则该时间线暂缺，出现后自动进入窗口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DefaultMonitoringSnapshotService implements MonitoringSnapshotService {

  /** 观察窗点数：5s 采样 × 360 点 ≈ 30 分钟 */
  static final int WINDOW_SIZE = 360;

  /** 最小采样间隔（多观看者共享时间线的守卫，请求节拍快于此值直接返回现有窗口） */
  static final long SAMPLE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);

  private static final String M_UPTIME = "process.uptime";
  private static final String M_CPU = "process.cpu.usage";
  private static final String M_HEAP_USED = "jvm.memory.used";
  private static final String M_HEAP_MAX = "jvm.memory.max";
  private static final String M_SINK_PHASE = "orcheng.sink.phase";
  private static final String M_SINK_DELIVERED = "orcheng.sink.position.delivered";
  private static final String M_SINK_COMMITTED = "orcheng.sink.position.committed";
  private static final String M_BP_REJECTING = "commandapi.backpressure.rejecting";
  private static final String M_QUEUE_DEPTH = "scheduler.queue.depth";
  private static final String M_DISK_DIRECTORY = "orcheng.disk.directory.bytes";

  /** 消息载荷 JSON 编码（字段名即与消费方的跨进程契约） */
  private static final ObjectMapper JSON = new ObjectMapper();

  private final MeterRegistry meterRegistry;
  private final AtomixCluster atomixCluster;

  /** 时间线缓冲（按声明顺序稳定输出） */
  private final Map<String, Buffer> buffers = new LinkedHashMap<>();

  /** RATE 类的上一采样原始值（按时间线 key） */
  private final Map<String, Prev> prevRaw = new TreeMap<>();

  private long lastSampleNanos;
  private long lastSampledAtMillis;

  public DefaultMonitoringSnapshotService(
      final MeterRegistry meterRegistry, final AtomixCluster atomixCluster) {
    this.meterRegistry = meterRegistry;
    this.atomixCluster = atomixCluster;
  }

  /** 注册跨节点快照 reply 处理器；采样含 meter 同步读，直接在消息线程执行（与本进程读时采样同语义） */
  public void register() {
    atomixCluster
        .getCommunicationService()
        .replyTo(
            SUBJECT,
            Function.identity(),
            (_, _) -> snapshot(),
            DefaultMonitoringSnapshotService::encode,
            Runnable::run);
  }

  public void unregister() {
    atomixCluster.getCommunicationService().unsubscribe(SUBJECT);
  }

  private record Prev(double raw, long nanos) {}

  private record Buffer(
      String key, Map<String, String> tags, ArrayDeque<MonitoringSnapshotVo.Point> points) {
    void append(final MonitoringSnapshotVo.Point point) {
      points.addLast(point);
      while (points.size() > WINDOW_SIZE) {
        points.pollFirst();
      }
    }
  }

  /** 序列声明：meter 名即时间线 key 根，读法决定取值方式 */
  private record Spec(String meterName, Read read) {}

  private enum Read {
    /** gauge 原值 */
    GAUGE,
    /** 计数器差分速率（次/秒 或 字节/秒） */
    RATE,
    /** timer 平均耗时（毫秒） */
    TIMER_MEAN_MS,
    /** timer 最大耗时（毫秒） */
    TIMER_MAX_MS
  }

  /** 时序 catalog（C1–C14，sink 滞后为派生序列见 appendSinkLag） */
  private static final List<Spec> SPECS =
      List.of(
          // C1 EL 三个水位
          new Spec("eventlog.position.written", Read.GAUGE),
          new Spec("eventlog.position.committed", Read.GAUGE),
          new Spec("eventlog.position.processed", Read.GAUGE),
          // C2 追加速率（按 context 的维度另成线）
          new Spec("eventlog.append.count", Read.RATE),
          new Spec("eventlog.append.context.count", Read.RATE),
          // C3 AIMD 流控
          new Spec("eventlog.flow.window", Read.GAUGE),
          new Spec("eventlog.flow.inflight", Read.GAUGE),
          // C4 背压
          new Spec("commandapi.backpressure.lag", Read.GAUGE),
          new Spec("commandapi.backpressure.rejected", Read.RATE),
          // C6/C7/C8 引擎与调度
          new Spec("orcheng.engine.timers.queued", Read.GAUGE),
          new Spec("orcheng.engine.timers.lag", Read.TIMER_MEAN_MS),
          new Spec("scheduler.timer.fired", Read.RATE),
          new Spec(M_QUEUE_DEPTH, Read.GAUGE),
          // C9/C10 journal
          new Spec("atomix_journal_append_rate", Read.RATE),
          new Spec("atomix_journal_append_data_rate", Read.RATE),
          new Spec("atomix_journal_size_bytes", Read.GAUGE),
          // C11 RocksDB 读写（Java 自采 FunctionCounter 累计值差分）
          new Spec("orcheng.rocksdb.bytes.read", Read.RATE),
          new Spec("orcheng.rocksdb.bytes.written", Read.RATE),
          // C12 RocksDB 内存占用（Block Cache 已用 + Memtable 已用，常驻 Pull Gauge）
          new Spec("orcheng.rocksdb.block.cache.usage.bytes", Read.GAUGE),
          new Spec("orcheng.rocksdb.memtable.size.bytes", Read.GAUGE),
          // C13 选举
          new Spec("atomix_election_triggered_count", Read.RATE),
          new Spec("atomix_election_latency_in_ms", Read.GAUGE),
          // C14 磁盘目录占用（DiskDirectoryMonitor 按 kind/partition/path 每目录一条线）
          new Spec(M_DISK_DIRECTORY, Read.GAUGE));

  /** 读时采样：距上次采样不足间隔直接返回现有窗口（summary 仍取实时值）；否则全量 catalog 采样后返回完整快照。 */
  @Override
  public synchronized MonitoringSnapshotVo snapshot() {
    final long nowNanos = System.nanoTime();
    if (lastSampleNanos != 0 && nowNanos - lastSampleNanos < SAMPLE_INTERVAL_NANOS) {
      return snapshotVo();
    }
    final long wall = System.currentTimeMillis();
    final java.util.Set<String> seenKeys = new java.util.HashSet<>();
    for (final Spec spec : SPECS) {
      for (final Meter meter : meterRegistry.find(spec.meterName()).meters()) {
        seenKeys.add(appendSpec(spec, meter, wall));
      }
    }
    appendSinkLag(wall, seenKeys);
    buffers.keySet().retainAll(seenKeys);
    prevRaw.keySet().retainAll(seenKeys);
    lastSampleNanos = nowNanos;
    lastSampledAtMillis = wall;
    return snapshotVo();
  }

  private String appendSpec(final Spec spec, final Meter meter, final long wall) {
    final Map<String, String> tags = sortedTags(meter);
    final String key = seriesKey(spec.meterName(), tags);
    final double value =
        switch (spec.read()) {
          case GAUGE -> ((Gauge) meter).value();
          case RATE -> rateOf(key, cumulativeOf(meter));
          case TIMER_MEAN_MS -> timerMeanMs((Timer) meter);
          case TIMER_MAX_MS -> ((Timer) meter).max(TimeUnit.MILLISECONDS);
        };
    buffer(key, tags).append(new MonitoringSnapshotVo.Point(wall, value));
    return key;
  }

  /** 速率差分的原始累计值：兼容 Counter、FunctionCounter（RocksDB 自采读写字节）与 Gauge 三形态 */
  private static double cumulativeOf(final Meter meter) {
    if (meter instanceof Counter counter) {
      return counter.count();
    }
    if (meter instanceof FunctionCounter functionCounter) {
      return functionCounter.count();
    }
    return ((Gauge) meter).value();
  }

  /** timer 均值：尚无观测时为 0 */
  private static double timerMeanMs(final Timer timer) {
    final long count = timer.count();
    return count == 0 ? 0 : timer.totalTime(TimeUnit.MILLISECONDS) / count;
  }

  /** 速率 = 本时间线相邻两次采样的原始值差分；窗口首点或 dtNanos<=0 记 0 防除零/NaN */
  private double rateOf(final String key, final double raw) {
    final long now = System.nanoTime();
    final Prev prev = prevRaw.put(key, new Prev(raw, now));
    if (prev == null) {
      return 0;
    }
    final long dtNanos = now - prev.nanos();
    return dtNanos <= 0 ? 0 : (raw - prev.raw()) / (dtNanos / 1e9);
  }

  private Buffer buffer(final String key, final Map<String, String> tags) {
    return buffers.computeIfAbsent(key, k -> new Buffer(k, tags, new ArrayDeque<>()));
  }

  /** C5 sink 滞后：delivered − committed（按 (partition, sink) 组合键配对，避免多分区互覆） */
  private void appendSinkLag(final long wall, final java.util.Set<String> seenKeys) {
    final Map<Map<String, String>, Double> delivered = gaugeByPartitionAndSink(M_SINK_DELIVERED);
    final Map<Map<String, String>, Double> committed = gaugeByPartitionAndSink(M_SINK_COMMITTED);
    for (final var entry : delivered.entrySet()) {
      final Double committedValue = committed.get(entry.getKey());
      if (committedValue == null) {
        continue;
      }
      final String key = seriesKey("sink.lag", entry.getKey());
      seenKeys.add(key);
      buffer(key, entry.getKey())
          .append(new MonitoringSnapshotVo.Point(wall, entry.getValue() - committedValue));
    }
  }

  /** stat 卡：进程/堆 + sink 相位/背压/队列深度（分区与领导数由前端从 /cluster/brokers 投影计算） */
  private List<MonitoringSnapshotVo.Stat> readSummary() {
    final List<MonitoringSnapshotVo.Stat> stats = new ArrayList<>();
    firstStat(M_UPTIME, "process.uptime").ifPresent(stats::add);
    firstStat(M_CPU, "process.cpu.usage").ifPresent(stats::add);
    stats.add(heapStat(M_HEAP_USED, "heap.used"));
    stats.add(heapStat(M_HEAP_MAX, "heap.max"));
    firstStat(M_SINK_PHASE, "sink.phase").ifPresent(stats::add);
    firstStat(M_BP_REJECTING, "backpressure.rejecting").ifPresent(stats::add);
    firstStat(M_QUEUE_DEPTH, "scheduler.queue.depth").ifPresent(stats::add);
    return stats;
  }

  private Optional<MonitoringSnapshotVo.Stat> firstStat(final String meterName, final String key) {
    final Meter meter = meterRegistry.find(meterName).meter();
    return meter instanceof Gauge gauge
        ? Optional.of(new MonitoringSnapshotVo.Stat(key, gauge.value(), Map.of()))
        : Optional.empty();
  }

  /** 堆内存聚合：area=heap 各池求和；max 侧 -1 表示未定义容量不计入 */
  private MonitoringSnapshotVo.Stat heapStat(final String meterName, final String key) {
    double sum = 0;
    for (final Meter meter : meterRegistry.find(meterName).tag("area", "heap").meters()) {
      final double value = ((Gauge) meter).value();
      sum += value > 0 ? value : 0;
    }
    return new MonitoringSnapshotVo.Stat(key, sum, Map.of());
  }

  private Map<Map<String, String>, Double> gaugeByPartitionAndSink(final String meterName) {
    final Map<Map<String, String>, Double> result = new java.util.LinkedHashMap<>();
    for (final Meter meter : meterRegistry.find(meterName).meters()) {
      final String sink = meter.getId().getTag("sink");
      if (sink == null) {
        continue;
      }
      final String partition = meter.getId().getTag("partition");
      final Map<String, String> tags = new TreeMap<>();
      tags.put("sink", sink);
      if (partition != null) {
        tags.put("partition", partition);
      }
      result.put(tags, ((Gauge) meter).value());
    }
    return result;
  }

  private MonitoringSnapshotVo snapshotVo() {
    final List<MonitoringSnapshotVo.Series> series = new ArrayList<>(buffers.size());
    for (final Buffer buffer : buffers.values()) {
      series.add(
          new MonitoringSnapshotVo.Series(
              buffer.key(), buffer.tags(), List.copyOf(buffer.points())));
    }
    return new MonitoringSnapshotVo(
        localNodeId(), lastSampledAtMillis, WINDOW_SIZE, readSummary(), series, readDirectories());
  }

  /** C14 目录占用快照：直读 DiskDirectoryMonitor 的 gauge 缓存值（不触发递归统计），按路径排序 */
  private List<MonitoringSnapshotVo.DiskDirectory> readDirectories() {
    final List<MonitoringSnapshotVo.DiskDirectory> result = new ArrayList<>();
    for (final Meter meter : meterRegistry.find(M_DISK_DIRECTORY).meters()) {
      if (meter instanceof Gauge gauge) {
        final var id = meter.getId();
        final String partitionTag = id.getTag("partition");
        final int partitionId;
        try {
          partitionId = partitionTag == null ? -1 : Integer.parseInt(partitionTag);
        } catch (final NumberFormatException ignored) {
          continue;
        }
        result.add(
            new MonitoringSnapshotVo.DiskDirectory(
                id.getTag("kind"), partitionId, id.getTag("path"), (long) gauge.value()));
      }
    }
    result.sort(Comparator.comparing(MonitoringSnapshotVo.DiskDirectory::path));
    return result;
  }

  private String localNodeId() {
    return atomixCluster.getMembershipService().getLocalMember().id().id();
  }

  private static byte[] encode(final MonitoringSnapshotVo vo) {
    return JSON.writeValueAsBytes(vo);
  }

  private static Map<String, String> sortedTags(final Meter meter) {
    final Map<String, String> tags = new TreeMap<>();
    for (final var tag : meter.getId().getTags()) {
      tags.put(tag.getKey(), tag.getValue());
    }
    return tags;
  }

  private static String seriesKey(final String prefix, final Map<String, String> tags) {
    if (tags.isEmpty()) {
      return prefix;
    }
    final StringBuilder builder = new StringBuilder(prefix).append('{');
    final var iterator = tags.entrySet().iterator();
    while (iterator.hasNext()) {
      final var entry = iterator.next();
      builder.append(entry.getKey()).append('=').append(entry.getValue());
      if (iterator.hasNext()) {
        builder.append(',');
      }
    }
    return builder.append('}').toString();
  }
}
