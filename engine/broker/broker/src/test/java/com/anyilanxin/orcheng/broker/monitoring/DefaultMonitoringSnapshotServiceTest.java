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
package com.anyilanxin.orcheng.broker.monitoring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.Member;
import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.monitoring.MonitoringSnapshotVo;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.Test;

/**
 * {@link DefaultMonitoringSnapshotService} 采样兼容测试：验证 {@link FunctionCounter} 形态的 RocksDB
 * 读写字节可正常采样，新增内存占用 Gauge 可正常采集，且旧 {@code rocksdb.cache.ratio} 不再出现。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class DefaultMonitoringSnapshotServiceTest {

  @Test
  void shouldSampleRocksdbFunctionCountersAndMemoryGaugesWithoutCacheRatio() {
    final var registry = new SimpleMeterRegistry();
    final var readBytes = new LongAdder();
    final var writeBytes = new LongAdder();
    readBytes.add(1024);
    writeBytes.add(2048);

    FunctionCounter.builder("orcheng.rocksdb.bytes.read", readBytes, LongAdder::doubleValue)
        .tag("partition", "1")
        .register(registry);
    FunctionCounter.builder("orcheng.rocksdb.bytes.written", writeBytes, LongAdder::doubleValue)
        .tag("partition", "1")
        .register(registry);

    final var cacheUsage = new AtomicLong(4096);
    final var memtableSize = new AtomicLong(8192);
    Gauge.builder("orcheng.rocksdb.block.cache.usage.bytes", cacheUsage, AtomicLong::doubleValue)
        .tag("partition", "1")
        .register(registry);
    Gauge.builder("orcheng.rocksdb.memtable.size.bytes", memtableSize, AtomicLong::doubleValue)
        .tag("partition", "1")
        .register(registry);

    final AtomixCluster cluster = mock(AtomixCluster.class);
    final ClusterMembershipService membership = mock(ClusterMembershipService.class);
    final Member local = mock(Member.class);
    when(cluster.getMembershipService()).thenReturn(membership);
    when(membership.getLocalMember()).thenReturn(local);
    when(local.id()).thenReturn(MemberId.from("broker-0"));

    final var service = new DefaultMonitoringSnapshotService(registry, cluster);
    final MonitoringSnapshotVo snapshot = service.snapshot();

    assertThat(snapshot.series())
        .extracting(MonitoringSnapshotVo.Series::key)
        .contains(
            "orcheng.rocksdb.bytes.read{partition=1}",
            "orcheng.rocksdb.bytes.written{partition=1}",
            "orcheng.rocksdb.block.cache.usage.bytes{partition=1}",
            "orcheng.rocksdb.memtable.size.bytes{partition=1}")
        .noneMatch(key -> key.startsWith("rocksdb.cache.ratio"));

    assertThat(valueOf(snapshot, "orcheng.rocksdb.block.cache.usage.bytes{partition=1}"))
        .isEqualTo(4096.0);
    assertThat(valueOf(snapshot, "orcheng.rocksdb.memtable.size.bytes{partition=1}"))
        .isEqualTo(8192.0);
  }

  private static double valueOf(final MonitoringSnapshotVo snapshot, final String key) {
    return snapshot.series().stream()
        .filter(s -> s.key().equals(key))
        .findFirst()
        .orElseThrow()
        .points()
        .getLast()
        .v();
  }
}
