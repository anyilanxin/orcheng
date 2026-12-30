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
package com.anyilanxin.orcheng.store.business.core.rocksdb.metrics;

import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.BLOCK_CACHE_PINNED_BYTES;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.BLOCK_CACHE_USAGE_BYTES;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.BYTES_READ;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.BYTES_WRITTEN;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.COMPACTION_BYTES_READ;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.COMPACTION_BYTES_WRITTEN;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.COMPACTION_TIME;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.MEMTABLE_SIZE_BYTES;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.PENDING_COMPACTION_BYTES;
import static com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc.SST_SIZE_BYTES;

import com.anyilanxin.orcheng.store.business.core.rocksdb.RocksdbLoggers;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.FunctionTimer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.ToLongFunction;
import org.rocksdb.HistogramType;
import org.rocksdb.LRUCache;
import org.rocksdb.RocksDB;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;
import org.slf4j.Logger;

/**
 * 分区级 RocksDB 监控采集器。
 *
 * <ul>
 *   <li>热路径读写字节数经 {@link LongAdder} 无锁累加（适配引擎 / Sink / 查询多 Actor 并发共享同一 DB 实例），以 {@link
 *       FunctionCounter} 暴露标准单调递增计数器；
 *   <li>内存 / SST / 待压实字节经低频 Pull Gauge 读取（{@link ReentrantReadWriteLock} 读锁保护 native 句柄生命周期，零热路径锁）；
 *   <li>Compaction 耗时与输入/输出字节经最小化 Pull {@link Statistics}（仅保留 {@link
 *       HistogramType#COMPACTION_TIME}，避免 {@code AbstractEventListener} JNI 回调在 fat jar ClassLoader
 *       下空指针崩溃）读取。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class RocksdbMetrics implements AutoCloseable {

  private static final Logger LOG = RocksdbLoggers.ROCKSDB_LOGGER;

  static final String PROP_MEMTABLE_SIZE = "rocksdb.cur-size-all-mem-tables";
  static final String PROP_SST_SIZE = "rocksdb.total-sst-files-size";
  static final String PROP_PENDING_COMPACTION = "rocksdb.estimate-pending-compaction-bytes";

  private final MeterRegistry registry;
  private final Tags tags;
  private final List<Meter.Id> registeredMeters = new ArrayList<>();

  /** 仅保护低频 Pull Gauge / Statistics 与一次性 unbind()，热路径 recordRead/recordWrite 不加锁 */
  private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();

  private RocksDB rocksDb;
  private LRUCache blockCache;
  private Statistics statistics;

  private final LongAdder readBytes = new LongAdder();
  private final LongAdder writeBytes = new LongAdder();

  /** 构造并立即注册全部 RocksDB 指标；DB 句柄需在 {@code open()} 成功后通过 {@link #bindDb(RocksDB)} 绑定。 */
  public RocksdbMetrics(
      final MeterRegistry registry, final int partitionId, final LRUCache blockCache) {
    this.registry = registry;
    final String partitionTag = String.valueOf(partitionId);
    tags = Tags.of("partition", partitionTag);
    this.blockCache = blockCache;

    registerFunctionCounter(BYTES_READ, readBytes);
    registerFunctionCounter(BYTES_WRITTEN, writeBytes);
    registerGauge(BLOCK_CACHE_USAGE_BYTES, () -> readCacheUsage(LRUCache::getUsage));
    registerGauge(BLOCK_CACHE_PINNED_BYTES, () -> readCacheUsage(LRUCache::getPinnedUsage));
    registerGauge(MEMTABLE_SIZE_BYTES, () -> readAggregatedLongProperty(PROP_MEMTABLE_SIZE));
    registerGauge(SST_SIZE_BYTES, () -> readAggregatedLongProperty(PROP_SST_SIZE));
    registerGauge(
        PENDING_COMPACTION_BYTES, () -> readAggregatedLongProperty(PROP_PENDING_COMPACTION));

    final var compactionTimer =
        FunctionTimer.builder(
                COMPACTION_TIME.getName(),
                this,
                RocksdbMetrics::readCompactionCount,
                RocksdbMetrics::readCompactionTotalMicros,
                TimeUnit.MICROSECONDS)
            .tags(tags)
            .description(COMPACTION_TIME.getDescription())
            .register(registry);
    registeredMeters.add(compactionTimer.getId());
    registerPullCounter(COMPACTION_BYTES_READ, TickerType.COMPACT_READ_BYTES);
    registerPullCounter(COMPACTION_BYTES_WRITTEN, TickerType.COMPACT_WRITE_BYTES);
  }

  /** 在 RocksDB {@code open()} 成功后绑定实例句柄，启用 Pull 属性采集。 */
  public void bindDb(final RocksDB rocksDb) {
    lifecycleLock.writeLock().lock();
    try {
      this.rocksDb = rocksDb;
    } finally {
      lifecycleLock.writeLock().unlock();
    }
  }

  /** 绑定用于 Pull 采集 compaction 耗时与字节数的原生 {@link Statistics} 句柄。 */
  public void bindStatistics(final Statistics statistics) {
    lifecycleLock.writeLock().lock();
    try {
      this.statistics = statistics;
    } finally {
      lifecycleLock.writeLock().unlock();
    }
  }

  /** 热路径无锁累加读取字节数。 */
  public void recordRead(final long bytes) {
    if (bytes > 0) {
      readBytes.add(bytes);
    }
  }

  /** 热路径无锁累加写入字节数。 */
  public void recordWrite(final long bytes) {
    if (bytes > 0) {
      writeBytes.add(bytes);
    }
  }

  /**
   * 摘除全部已注册指标并置空 native 句柄引用（幂等）。须在释放 DB / {@link LRUCache} / {@link Statistics} native
   * 资源之前调用，写锁等待正在执行的低频 scrape 结束，物理消除关库期 UAF 风险。
   */
  public void unbind() {
    lifecycleLock.writeLock().lock();
    try {
      rocksDb = null;
      blockCache = null;
      statistics = null;
      for (final Meter.Id id : registeredMeters) {
        registry.remove(id);
      }
      registeredMeters.clear();
    } finally {
      lifecycleLock.writeLock().unlock();
    }
  }

  @Override
  public void close() {
    unbind();
  }

  private void registerFunctionCounter(final RocksdbMetricsDoc doc, final LongAdder adder) {
    final var counter =
        FunctionCounter.builder(doc.getName(), adder, LongAdder::doubleValue)
            .tags(tags)
            .description(doc.getDescription())
            .register(registry);
    registeredMeters.add(counter.getId());
  }

  private void registerPullCounter(final RocksdbMetricsDoc doc, final TickerType ticker) {
    final var counter =
        FunctionCounter.builder(doc.getName(), this, m -> m.readTickerCount(ticker))
            .tags(tags)
            .description(doc.getDescription())
            .register(registry);
    registeredMeters.add(counter.getId());
  }

  private void registerGauge(
      final RocksdbMetricsDoc doc, final java.util.function.Supplier<Number> supplier) {
    final var gauge =
        Gauge.builder(doc.getName(), supplier)
            .tags(tags)
            .description(doc.getDescription())
            .register(registry);
    registeredMeters.add(gauge.getId());
  }

  private double readCacheUsage(final ToLongFunction<LRUCache> getter) {
    lifecycleLock.readLock().lock();
    try {
      if (blockCache == null || !blockCache.isOwningHandle()) {
        return 0.0;
      }
      return getter.applyAsLong(blockCache);
    } catch (final Exception e) {
      LOG.debug("Failed to get RocksDB block cache usage", e);
      return 0.0;
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  private double readTickerCount(final TickerType ticker) {
    lifecycleLock.readLock().lock();
    try {
      if (statistics == null || !statistics.isOwningHandle()) {
        return 0.0;
      }
      return statistics.getTickerCount(ticker);
    } catch (final Exception e) {
      LOG.debug("Failed to get RocksDB ticker {}", ticker, e);
      return 0.0;
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  private long readCompactionCount() {
    lifecycleLock.readLock().lock();
    try {
      if (statistics == null || !statistics.isOwningHandle()) {
        return 0L;
      }
      return statistics.getHistogramData(HistogramType.COMPACTION_TIME).getCount();
    } catch (final Exception e) {
      LOG.debug("Failed to get RocksDB compaction count", e);
      return 0L;
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  private double readCompactionTotalMicros() {
    lifecycleLock.readLock().lock();
    try {
      if (statistics == null || !statistics.isOwningHandle()) {
        return 0.0;
      }
      return statistics.getHistogramData(HistogramType.COMPACTION_TIME).getSum();
    } catch (final Exception e) {
      LOG.debug("Failed to get RocksDB compaction total duration", e);
      return 0.0;
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  private double readAggregatedLongProperty(final String property) {
    lifecycleLock.readLock().lock();
    try {
      if (rocksDb == null || !rocksDb.isOwningHandle()) {
        return 0.0;
      }
      return rocksDb.getAggregatedLongProperty(property);
    } catch (final Exception e) {
      LOG.debug("Failed to get RocksDB property {}", property, e);
      return 0.0;
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }
}
