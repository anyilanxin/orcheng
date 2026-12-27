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
package com.anyilanxin.orcheng.store.business;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 有序全局分发仓储单元测试：序号流水、队首保序、扩容补队（缺号显式报错）、安全 GC 水位与缩容清理。 */
class DistributeParallelRepositoryTest {
  @TempDir Path tempDir;

  private KvStore db;

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void shouldPersistSequenceQueueAndAdvanceInStrictOrder() {
    final var repo = repository().distributeParallelRepository();

    repo.saveWithSequence(101L, newDistRecord(101L, 1L, List.of(2, 3)));
    repo.saveWithSequence(102L, newDistRecord(102L, 2L, List.of(2, 3)));

    assertEquals(2L, repo.getLatestDistSeq());
    assertEquals(2L, repo.getLastAppliedDistSeq());
    assertEquals(List.of(2, 3), repo.getManagedPartitionIds());
    assertNotNull(repo.getLogEntry(1L));
    assertNotNull(repo.getLogEntry(2L));

    // 分区 2 和 3 的队首均为 distSeq=1
    assertEquals(new QueueHead(2, 1L, 101L, false), repo.getPartitionQueueHead(2));
    assertEquals(new QueueHead(3, 1L, 101L, false), repo.getPartitionQueueHead(3));

    // 分区 2 ACK distSeq=1 -> 队首推进为 distSeq=2
    repo.ackDistributeWithQueue(101L, 2, 1L, false);
    assertEquals(new QueueHead(2, 2L, 102L, false), repo.getPartitionQueueHead(2));
    assertEquals(1L, repo.getManagedPartition(2).ackedDistSeq());
    assertEquals(List.of(3), repo.getDistributeRemainIndex(101L));

    // 缩容移除分区 3：将使 101 归零
    assertEquals(List.of(101L), repo.findDistributionsBecomingEmptyOnRemove(3));
    repo.removeManagedPartition(3);
    assertEquals(List.of(2), repo.getManagedPartitionIds());
    assertNull(repo.getPartitionQueueHead(3));
    assertFalse(repo.haveDistributeAck(101L));
    assertEquals(List.of(2), repo.getDistributeRemainIndex(102L));
  }

  @Test
  void shouldScaleUpWithCatchUpOnlyAndFailFastOnMissingLogSeq() {
    final var repo = repository().distributeParallelRepository();
    repo.saveWithSequence(101L, newDistRecord(101L, 1L, List.of(2)));
    repo.saveWithSequence(102L, newDistRecord(102L, 2L, List.of(2)));
    repo.ackDistributeWithQueue(101L, 2, 1L, false);
    repo.ackDistributeWithQueue(102L, 2, 2L, false);

    // 快照水位停在 1，虽然在线分区 2 已 ACK 到 2，GC 水位仍受快照水位约束
    assertEquals(1L, repo.computeSafeGcWatermark(1L));
    assertEquals(1, repo.gcDistributeLog(1L));
    assertNull(repo.getLogEntry(1L));
    assertNotNull(repo.getLogEntry(2L));

    // 新分区 4 快照水位为 1，补齐 seq=2 且 catchUpOnly=true
    repo.scaleUpPartition(4, 1L);
    assertEquals(new QueueHead(4, 2L, 102L, true), repo.getPartitionQueueHead(4));
    assertTrue(repo.getManagedPartition(4).syncing());

    // catchUpOnly ACK 不影响原 DISTRIBUTE_PARALLEL_INDEX，且队空水位齐平后清除 syncing
    repo.ackDistributeWithQueue(102L, 4, 2L, true);
    assertNull(repo.getPartitionQueueHead(4));
    assertFalse(repo.getManagedPartition(4).syncing());
    assertEquals(2L, repo.getManagedPartition(4).ackedDistSeq());

    // 快照水位滞后至已裁剪区间时（新分区）必须显式抛错，禁止静默跳过
    assertThrows(IllegalStateException.class, () -> repo.scaleUpPartition(5, 0L));

    // 已达 seq=2 且 seq=1 已 GC 的已知分区收到迟到旧包（snapDistSeq=0）：绝不回滚水位、绝不抛错
    repo.scaleUpPartition(2, 0L);
    assertEquals(2L, repo.getManagedPartition(2).ackedDistSeq());
    assertNull(repo.getPartitionQueueHead(2));
  }

  @Test
  void shouldNotFabricateAckedSeqWhenDiscoveringUnknownPartitionAtHigherSeq() {
    final var repo = repository().distributeParallelRepository();
    repo.saveWithSequence(201L, newDistRecord(201L, 1L, List.of(2)));
    // 分区 3 在 distSeq=2 时才首次出现，ackedDistSeq 必须为 0L 而非虚报 1L
    repo.saveWithSequence(202L, newDistRecord(202L, 2L, List.of(2, 3)));
    assertEquals(0L, repo.getManagedPartition(3).ackedDistSeq());
    assertTrue(repo.getManagedPartition(3).syncing());
  }

  private DistributeParallelRecord newDistRecord(
      final long distributeId, final long distSeq, final List<Integer> targets) {
    return new DistributeParallelRecord()
        .setDistributeId(distributeId)
        .setDistSeq(distSeq)
        .setDistributeRecordId(distributeId + 1000)
        .setDistributeRecordValueType(ValueType.DEPLOYMENT)
        .setDistributeRecordLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE)
        .setLifeCycle(DistributeParallelLifeCycle.CREATE_DISTRIBUTED)
        .setDistributeIndex(targets);
  }

  private RocksdbBusinessRepository repository() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }
}
