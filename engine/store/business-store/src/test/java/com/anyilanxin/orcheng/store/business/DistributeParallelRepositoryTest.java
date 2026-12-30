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
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.PartitionQueueStats;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 有序全局分发仓储单元测试：调度中心权威预登记、严禁懒登记、防僵尸复活、队首保序、安全 GC 水位与缩容清理。 */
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
    repo.registerManagedPartitions(List.of(1, 2, 3));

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

    // 防僵尸复活：缩容删除分区 3 后迟到 ACK 绝不重新写回受管台账
    repo.ackDistributeWithQueue(102L, 3, 2L, false);
    assertNull(repo.getManagedPartition(3));
    assertEquals(List.of(2), repo.getManagedPartitionIds());
  }

  @Test
  void shouldScaleUpWithCatchUpOnlyAndFailFastOnMissingLogSeq() {
    final var repo = repository().distributeParallelRepository();
    repo.registerManagedPartitions(List.of(2));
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
  void shouldRejectUnregisteredTargetInSaveWithSequence() {
    final var repo = repository().distributeParallelRepository();
    repo.registerManagedPartitions(List.of(2));
    // 分区 3 未经调度中心登记：严禁懒登记，必须显式抛错暴露不变量破坏
    assertThrows(
        IllegalStateException.class,
        () -> repo.saveWithSequence(201L, newDistRecord(201L, 1L, List.of(2, 3))));
  }

  @Test
  void shouldRegisterIdempotentlyCatchUpCompleteHistoryAndPreserveZeroWhenGcTruncated() {
    final var repo = repository().distributeParallelRepository();
    // 模拟冷启动 5 分区（P5 从未上线）
    repo.registerManagedPartitions(List.of(2, 3, 4, 5));
    repo.saveWithSequence(301L, newDistRecord(301L, 1L, List.of(2, 3, 4, 5)));
    repo.saveWithSequence(302L, newDistRecord(302L, 2L, List.of(2, 3, 4, 5)));
    repo.ackDistributeWithQueue(301L, 2, 1L, false);
    repo.ackDistributeWithQueue(302L, 2, 2L, false);

    // P5 始终离线钉住 minAcked=0，安全 GC 绝不会裁剪历史流水
    assertEquals(0L, repo.computeSafeGcWatermark(2L));
    assertEquals(0, repo.gcDistributeLog(repo.computeSafeGcWatermark(2L)));

    // 幂等重登记不得回退 P2 已推进水位
    repo.registerManagedPartitions(List.of(1, 2, 6));
    assertEquals(2L, repo.getManagedPartition(2).ackedDistSeq());
    assertFalse(repo.getManagedPartition(2).syncing());
    // 新补登 P6 在历史完整时按 catchUpOnly=true 补齐 1..2
    assertEquals(0L, repo.getManagedPartition(6).ackedDistSeq());
    assertTrue(repo.getManagedPartition(6).syncing());
    assertEquals(new QueueHead(6, 1L, 301L, true), repo.getPartitionQueueHead(6));

    // 若历史首段被 GC 截断，新补登 P7 严禁伪造 acked=latest，须保持 acked=0/syncing=true
    repo.gcDistributeLog(1L);
    repo.registerManagedPartitions(List.of(7));
    assertEquals(0L, repo.getManagedPartition(7).ackedDistSeq());
    assertTrue(repo.getManagedPartition(7).syncing());
    assertNull(repo.getPartitionQueueHead(7));
  }

  @Test
  void shouldReportPartitionQueueStatsAccurately() {
    final var repo = repository().distributeParallelRepository();
    repo.registerManagedPartitions(List.of(2, 3));

    // 空队列返回 (0, -1)
    assertEquals(new PartitionQueueStats(0, -1L), repo.getPartitionQueueStats(2));
    assertEquals(new PartitionQueueStats(0, -1L), repo.getPartitionQueueStats(99));

    repo.saveWithSequence(401L, newDistRecord(401L, 1L, List.of(2, 3)));
    repo.saveWithSequence(402L, newDistRecord(402L, 2L, List.of(2)));
    repo.saveWithSequence(403L, newDistRecord(403L, 3L, List.of(2, 3)));

    assertEquals(new PartitionQueueStats(3, 1L), repo.getPartitionQueueStats(2));
    assertEquals(new PartitionQueueStats(2, 1L), repo.getPartitionQueueStats(3));

    repo.ackDistributeWithQueue(401L, 2, 1L, false);
    assertEquals(new PartitionQueueStats(2, 2L), repo.getPartitionQueueStats(2));

    repo.ackDistributeWithQueue(402L, 2, 2L, false);
    repo.ackDistributeWithQueue(403L, 2, 3L, false);
    assertEquals(new PartitionQueueStats(0, -1L), repo.getPartitionQueueStats(2));
  }

  @Test
  void shouldBookkeepImmediatelyOnPreRegisterPruneUpToSnapAndBackfillGapsOnScaleUp() {
    final var repo = repository().distributeParallelRepository();
    repo.registerManagedPartitions(List.of(2));
    repo.saveWithSequence(501L, newDistRecord(501L, 1L, List.of(2)));
    repo.saveWithSequence(502L, newDistRecord(502L, 2L, List.of(2)));
    repo.ackDistributeWithQueue(501L, 2, 1L, false);
    repo.ackDistributeWithQueue(502L, 2, 2L, false);

    // 扩容 2 -> 4 前置预登记 P3、P4（「存在即记账」，幂等跳过已转正 P2，绝不降级 P2）
    repo.registerManagedPartitions(List.of(2, 3, 4), true);
    assertEquals(List.of(2, 3, 4), repo.getManagedPartitionIds());
    assertEquals(List.of(2), repo.getReadyManagedPartitionIds());
    assertEquals(List.of(2, 3, 4), repo.getAllRecordedPartitionIds());
    assertFalse(repo.getManagedPartition(2).awaitingScaleUp());
    assertEquals(2L, repo.getManagedPartition(2).ackedDistSeq());
    assertTrue(repo.getManagedPartition(3).awaitingScaleUp());
    assertTrue(repo.getManagedPartition(4).awaitingScaleUp());

    // 场景 A：登记后、拍镜像前发起新部署 seq=3（自动记入 P3/P4 队列与 INDEX，catchUpOnly=false）
    repo.saveWithSequence(503L, newDistRecord(503L, 3L, List.of(2, 3, 4)));
    assertEquals(new QueueHead(3, 3L, 503L, false), repo.getPartitionQueueHead(3));
    assertEquals(List.of(2, 3, 4), repo.getDistributeRemainIndex(503L));
    repo.ackDistributeWithQueue(503L, 2, 3L, false);

    // 情况 2：拍完 P3 引导镜像（S_snap=3）后又发起新部署 seq=4, 5（P2 迅速 ACK，仅剩 P3/P4 在途）；
    // 因 P3/P4 acked=0 钉住 GC，DISTRIBUTE_LOG[3..5] 绝不会被裁剪
    repo.saveWithSequence(504L, newDistRecord(504L, 4L, List.of(2, 3, 4)));
    repo.saveWithSequence(505L, newDistRecord(505L, 5L, List.of(2, 3, 4)));
    repo.ackDistributeWithQueue(504L, 2, 4L, false);
    repo.ackDistributeWithQueue(505L, 2, 5L, false);
    assertEquals(0L, repo.computeSafeGcWatermark(5L));
    assertEquals(0, repo.gcDistributeLog(repo.computeSafeGcWatermark(5L)));
    assertNotNull(repo.getLogEntry(4L));
    assertNotNull(repo.getLogEntry(5L));

    // P3 在 waiting 态收到早到 ACK 必须保留 awaitingScaleUp=true 不提前转正
    repo.ackDistributeWithQueue(503L, 3, 3L, false);
    assertTrue(repo.getManagedPartition(3).awaitingScaleUp());
    assertEquals(3L, repo.getManagedPartition(3).ackedDistSeq());

    // 模拟 P3 携更旧快照水位 S_snap=1 调用 scaleUpPartition：单调不回退至 1，保持 ackedDistSeq=3
    repo.scaleUpPartition(3, 1L);
    assertFalse(repo.getManagedPartition(3).awaitingScaleUp());
    assertEquals(3L, repo.getManagedPartition(3).ackedDistSeq());
    assertTrue(repo.hasQueueEntry(3, 4L));
    assertTrue(repo.hasQueueEntry(3, 5L));

    // P4 在 seq=3 上已仅剩自己（P2、P3 均已确认），新增 seq=6 仅投 P4：验证裁低不同水位时准确返回归零项
    repo.saveWithSequence(506L, newDistRecord(506L, 6L, List.of(4)));
    assertEquals(List.of(503L), repo.findDistributionsBecomingEmptyOnPruneUpTo(4, 3L));
    assertEquals(List.of(503L, 506L), repo.findDistributionsBecomingEmptyOnPruneUpTo(4, 6L));

    // P4 以 S_snap=3 转正（模拟场景 A + 情况 2）：
    // ① 自动删掉 <= 3 的冗余队列项 seq=3 并摘除 INDEX[503]
    // ② 保留 > 3 的原有队列项 seq=4, 5, 6（原 catchUpOnly=false 不丢失）
    // ③ 清除 awaitingScaleUp=false，保留 syncing=true 立即推队首 seq=4
    repo.scaleUpPartition(4, 3L);
    assertFalse(repo.getManagedPartition(4).awaitingScaleUp());
    assertTrue(repo.getManagedPartition(4).syncing());
    assertEquals(3L, repo.getManagedPartition(4).ackedDistSeq());
    assertFalse(repo.hasQueueEntry(4, 3L));
    assertFalse(repo.haveDistributeAck(503L));
    assertEquals(new QueueHead(4, 4L, 504L, false), repo.getPartitionQueueHead(4));

    // 情况 1：P4 追平 4, 5, 6 后队空且水位齐平；若 P3 携老快照 S_snap=1 转正，自动补插 (1, 3] 缺口 catchUpOnly=true
    repo.ackDistributeWithQueue(504L, 4, 4L, false);
    repo.ackDistributeWithQueue(505L, 4, 5L, false);
    repo.ackDistributeWithQueue(506L, 4, 6L, false);
    assertFalse(repo.getManagedPartition(4).syncing());
    assertNull(repo.getPartitionQueueHead(4));

    // 老快照边界：新分区 P5 携 S_snap=1 转正，自动补插 seq=2..6 (catchUpOnly=true)
    repo.scaleUpPartition(5, 1L);
    assertFalse(repo.getManagedPartition(5).awaitingScaleUp());
    assertTrue(repo.getManagedPartition(5).syncing());
    assertEquals(new QueueHead(5, 2L, 502L, true), repo.getPartitionQueueHead(5));
    assertTrue(repo.hasQueueEntry(5, 6L));

    // 情况 1 完整解锁 GC：将 P3 转正至 latest=6（裁低队列并解锁）
    repo.scaleUpPartition(3, 6L);
    assertFalse(repo.getManagedPartition(3).awaitingScaleUp());
    assertFalse(repo.getManagedPartition(3).syncing());
    assertNull(repo.getPartitionQueueHead(3));
    assertEquals(1L, repo.computeSafeGcWatermark(6L));
    // P5 追平至 6 后，由于 P2 最高仅确认到 seq=5（seq=6 仅投 P4），安全水位正确停在 5L
    for (long seq = 2L; seq <= 6L; seq++) {
      repo.ackDistributeWithQueue(500L + seq, 5, seq, true);
    }
    assertEquals(5L, repo.computeSafeGcWatermark(6L));
    assertEquals(5, repo.gcDistributeLog(5L));
    assertNotNull(repo.getLogEntry(6L));
  }

  @Test
  void shouldNotLeakManagedPartitionKeyWhenGcDistributeLogRunsInSameTransactionAsScaleUp()
      throws Exception {
    final var businessRepo = repository();
    final var repo = businessRepo.distributeParallelRepository();
    repo.registerManagedPartitions(List.of(2));
    repo.saveWithSequence(601L, newDistRecord(601L, 1L, List.of(2)));
    repo.ackDistributeWithQueue(601L, 2, 1L, false);

    // 复现 PartitionScaleUpProcessor 同事务先后执行 scaleUpPartition(写 DISTRIBUTE_MANAGED_PARTITION=11)
    // 与 gcDistributeLog(扫 DISTRIBUTE_LOG=10)
    final var tx = businessRepo.getContext().getCurrentTransaction();
    final int[] deleted = {0};
    tx.run(
        () -> {
          repo.scaleUpPartition(4, 1L);
          final long safeWm = repo.computeSafeGcWatermark(1L);
          assertEquals(1L, safeWm);
          deleted[0] = repo.gcDistributeLog(safeWm);
        });
    tx.commit();

    assertEquals(1, deleted[0]);
    assertNull(repo.getLogEntry(1L));
    assertNotNull(repo.getManagedPartition(4));
    assertEquals(1L, repo.getManagedPartition(4).ackedDistSeq());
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
