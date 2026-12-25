/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.store.business.core.rocksdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.store.business.core.rocksdb.metrics.RocksdbMetricsDoc;
import com.anyilanxin.orcheng.store.business.core.types.StringType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.FlushOptions;

/**
 * 基于真实多列族 OptimisticTransactionDB 的 {@link RocksdbMetricsDoc} 自采指标测试： 读写字节精确口径、Pull
 * 内存/SST/待压实属性、无 Statistics 下的 Compaction 事件回调、关库摘除干净。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class RocksdbMetricsTest {

  private static final int PARTITION_ID = 3;
  private static final String PARTITION_TAG = String.valueOf(PARTITION_ID);

  @TempDir Path tempDir;

  @Test
  void shouldRecordReadWriteBytesAndPullPropertiesAndCompactionAndUnbindOnClose()
      throws Exception {
    final var registry = new SimpleMeterRegistry();
    final var db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.toString(),
                registry,
                PARTITION_ID,
                new RocksdbConfiguration(),
                TestColumnFamilies.DEFAULT);

    // 1. 确认 10 个常驻指标全部注册且带 partition tag
    for (final RocksdbMetricsDoc doc : RocksdbMetricsDoc.values()) {
      assertThat(registry.find(doc.getName()).tag("partition", PARTITION_TAG).meter())
          .as("metric %s should be registered", doc.getName())
          .isNotNull();
    }

    final var cf =
        db.createColumnFamily(
            TestColumnFamilies.FIRST, db.createTransactionContext(), new StringType(), new StringType());

    final String k1 = "alpha";
    final String v1 = "value-001";
    final var key1 = new StringType();
    key1.wrapString(k1);
    final var val1 = new StringType();
    val1.wrapString(v1);

    // StringType 序列化含自身长度头，物理长度直接取 getLength()（key 再加 4 字节虚拟列族号前缀）
    final int k1PhysLen = Integer.BYTES + key1.getLength();
    final int v1Len = val1.getLength();

    // put: keyLength + valueLength
    cf.put(key1, val1);
    long expectedWrite = k1PhysLen + v1Len;
    long expectedRead = 0;

    // get 命中
    assertThat(cf.get(key1)).isNotNull();
    expectedRead += k1PhysLen + v1Len;

    // get 未命中不计
    final var missingKey = new StringType();
    missingKey.wrapString("missing");
    assertThat(cf.get(missingKey)).isNull();

    // exists 命中
    assertThat(cf.exists(key1)).isTrue();
    expectedRead += k1PhysLen + v1Len;

    // exists 未命中不计
    assertThat(cf.exists(missingKey)).isFalse();

    // 正序迭代命中 1 条（key+value）
    cf.forEach((k, v) -> {});
    expectedRead += k1PhysLen + v1Len;

    // 逆序迭代命中 1 条（key+value）
    cf.whileTrueReverse((k, v) -> true);
    expectedRead += k1PhysLen + v1Len;

    // count 仅计 key
    assertThat(cf.count()).isEqualTo(1L);
    expectedRead += k1PhysLen;

    // delete 计 keyLength
    cf.delete(key1);
    expectedWrite += k1PhysLen;

    assertThat(functionCounter(registry, RocksdbMetricsDoc.BYTES_WRITTEN))
        .isEqualTo(expectedWrite);
    assertThat(functionCounter(registry, RocksdbMetricsDoc.BYTES_READ)).isEqualTo(expectedRead);

    // 2. Pull 型 Gauge 属性在 OptimisticTransactionDB 下可读且非负
    assertThat(gauge(registry, RocksdbMetricsDoc.BLOCK_CACHE_USAGE_BYTES)).isGreaterThanOrEqualTo(0);
    assertThat(gauge(registry, RocksdbMetricsDoc.BLOCK_CACHE_PINNED_BYTES))
        .isGreaterThanOrEqualTo(0);
    assertThat(gauge(registry, RocksdbMetricsDoc.MEMTABLE_SIZE_BYTES)).isGreaterThanOrEqualTo(0);
    assertThat(gauge(registry, RocksdbMetricsDoc.SST_SIZE_BYTES)).isGreaterThanOrEqualTo(0);
    assertThat(gauge(registry, RocksdbMetricsDoc.PENDING_COMPACTION_BYTES))
        .isGreaterThanOrEqualTo(0);

    // 3. 写入多批并 flush + compactRange，实证无 Statistics 下 Compaction 事件回调生效
    final String payload = "x".repeat(512);
    for (int round = 0; round < 2; round++) {
      for (int i = 0; i < 64; i++) {
        final var k = new StringType();
        k.wrapString("ck-" + i);
        final var v = new StringType();
        v.wrapString(payload + "-" + round);
        cf.put(k, v);
      }
      try (final var flushOptions = new FlushOptions().setWaitForFlush(true)) {
        db.getRocksdb().flush(flushOptions, db.columnFamilyHandle(TestColumnFamilies.FIRST));
      }
    }
    try (final var compactOptions = new CompactRangeOptions()) {
      db.getRocksdb()
          .compactRange(
              db.columnFamilyHandle(TestColumnFamilies.FIRST), null, null, compactOptions);
    }

    assertThat(gauge(registry, RocksdbMetricsDoc.SST_SIZE_BYTES)).isGreaterThan(0);
    final Timer compactionTimer =
        registry
            .get(RocksdbMetricsDoc.COMPACTION_TIME.getName())
            .tag("partition", PARTITION_TAG)
            .timer();
    assertThat(compactionTimer.count()).isGreaterThan(0);
    assertThat(compactionTimer.totalTime(TimeUnit.NANOSECONDS)).isGreaterThanOrEqualTo(0);
    assertThat(counter(registry, RocksdbMetricsDoc.COMPACTION_BYTES_READ)).isGreaterThan(0);
    assertThat(counter(registry, RocksdbMetricsDoc.COMPACTION_BYTES_WRITTEN)).isGreaterThan(0);

    // 4. 关库后全部 meter 干净摘除且二次 close 幂等
    db.close();
    db.close();
    for (final RocksdbMetricsDoc doc : RocksdbMetricsDoc.values()) {
      assertThat(registry.find(doc.getName()).tag("partition", PARTITION_TAG).meter())
          .as("metric %s should be removed after close", doc.getName())
          .isNull();
    }
  }

  @Test
  void shouldNotRegisterMetricsWhenRegistryIsNull() throws Exception {
    final var db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.toString(),
                null,
                PARTITION_ID,
                new RocksdbConfiguration(),
                TestColumnFamilies.DEFAULT);
    try {
      final var cf =
          db.createColumnFamily(
              TestColumnFamilies.FIRST,
              db.createTransactionContext(),
              new StringType(),
              new StringType());
      final var k = new StringType();
      k.wrapString("k");
      final var v = new StringType();
      v.wrapString("v");
      cf.put(k, v);
      assertThat(cf.get(k)).isNotNull();
    } finally {
      db.close();
    }
  }

  private static double functionCounter(
      final SimpleMeterRegistry registry, final RocksdbMetricsDoc doc) {
    final FunctionCounter fc =
        registry.get(doc.getName()).tag("partition", PARTITION_TAG).functionCounter();
    return fc.count();
  }

  private static double counter(final SimpleMeterRegistry registry, final RocksdbMetricsDoc doc) {
    final Counter counter = registry.get(doc.getName()).tag("partition", PARTITION_TAG).counter();
    return counter.count();
  }

  private static double gauge(final SimpleMeterRegistry registry, final RocksdbMetricsDoc doc) {
    final Gauge gauge = registry.get(doc.getName()).tag("partition", PARTITION_TAG).gauge();
    return gauge.value();
  }
}
