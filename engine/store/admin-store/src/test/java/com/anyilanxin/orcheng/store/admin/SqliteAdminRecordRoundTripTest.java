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
package com.anyilanxin.orcheng.store.admin;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.AdminValueType;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed.DelayedRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchType;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Record↔SQL 行往返与生命周期回归（承接 RocksdbAdminRepositoryTest 覆盖面）：
 * position/key/delayed/node/shard 子域、业务计划终态落库/单槽释放/前任 GC/失败回插链头，
 * 外加确定性回归——同一 applier 序列在两个库上重放，逻辑内容摘要必须一致。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class SqliteAdminRecordRoundTripTest {
  @TempDir Path directory;

  @Test
  void shouldTrackProcessedPosition() {
    try (var store = SqliteAdminStore.open(directory)) {
      assertThat(store.positionRepository().getLastSuccessfulProcessedRecordPosition()).isEqualTo(-1L);
      store.runInTransaction(() -> store.positionRepository().markAsProcessed(42L));
      assertThat(store.positionRepository().getLastSuccessfulProcessedRecordPosition()).isEqualTo(42L);
      store.runInTransaction(() -> store.positionRepository().markAsProcessed(100L));
      assertThat(store.positionRepository().getLastSuccessfulProcessedRecordPosition()).isEqualTo(100L);
    }
  }

  @Test
  void shouldGenerateMonotonicallyIncreasingKeys() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var first = store.callInTransaction(() -> store.keyRepository().nextKey());
      final var second = store.callInTransaction(() -> store.keyRepository().nextKey());
      assertThat(second).isGreaterThan(first);
      // 重放日志里的更高 key 必须顶高水位，避免新分配 key 与重放 key 冲突
      store.runInTransaction(() -> store.keyRepository().setKeyIfHigher(first + 1_000));
      final var third = store.callInTransaction(() -> store.keyRepository().nextKey());
      assertThat(third).isGreaterThan(first + 1_000);
    }
  }

  @Test
  void shouldPersistPositionAndKeysAcrossReopen() {
    try (var store = SqliteAdminStore.open(directory)) {
      store.runInTransaction(() -> store.positionRepository().markAsProcessed(77L));
      final var lastKey = store.callInTransaction(() -> store.keyRepository().nextKey());
      // 重开后 position 与 key 水位都在（文件落盘，非会话态）
      try (var reopened = SqliteAdminStore.open(directory)) {
        assertThat(reopened.positionRepository().getLastSuccessfulProcessedRecordPosition()).isEqualTo(77L);
        assertThat(reopened.callInTransaction(() -> reopened.keyRepository().nextKey())).isGreaterThan(lastKey);
      }
    }
  }

  @Test
  void shouldSaveReadAndDeleteDelayedRecords() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var delayed = store.delayedRepository();
      store.runInTransaction(
          () ->
              delayed.save(
                  10L,
                  new DelayedRecord()
                      .setDelayedId(10L)
                      .setDueDate(1_000L)
                      .setDispatchPlanId(1L)
                      .setDispatchPlanExecutionId(2L)
                      .setPartitionType(PartitionType.BUSINESS)
                      .setDelayedType(DelayedType.BUSINESS_EXECUTION)));
      final var read = delayed.getDispatchDelayed(10L);
      assertThat(read).isNotNull();
      assertThat(read.getDueDate()).isEqualTo(1_000L);
      assertThat(read.getPartitionType()).isEqualTo(PartitionType.BUSINESS);
      assertThat(read.getDelayedType()).isEqualTo(DelayedType.BUSINESS_EXECUTION);
      assertThat(read.getDispatchPlanId()).isEqualTo(1L);
      assertThat(read.getDispatchPlanExecutionId()).isEqualTo(2L);
      assertThat(delayed.getDispatchDelayed(999L)).isNull();
      store.runInTransaction(() -> delayed.delete(10L, null));
      assertThat(delayed.getDispatchDelayed(10L)).isNull();
    }
  }

  @Test
  void shouldProcessDueDelayedRecordsInDueDateOrder() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var delayed = store.delayedRepository();
      store.runInTransaction(
          () -> {
            delayed.save(1L, delayedRecord(1L, 100L));
            delayed.save(2L, delayedRecord(2L, 200L));
            delayed.save(3L, delayedRecord(3L, 300L));
          });
      final var visited = new ArrayList<Long>();
      final var nextDueDate =
          store.callInTransaction(
              () ->
                  delayed.processDelayBefore(
                      250L,
                      record -> {
                        visited.add(record.getDelayedId());
                        return true;
                      }));
      assertThat(visited).containsExactly(1L, 2L);
      assertThat(nextDueDate).isEqualTo(300L);
      // processDelayBefore 只扫描不删除：删除由消费方经生命周期（applier delete）落账，
      // 删除 1L 后下一轮扫描它被跳过（行不存在即消费完毕）
      store.runInTransaction(() -> delayed.delete(1L, null));
      final var secondRound = new ArrayList<Long>();
      final var afterAll =
          store.callInTransaction(
              () -> delayed.processDelayBefore(350L, record -> {
                secondRound.add(record.getDelayedId());
                return true;
              }));
      assertThat(secondRound).containsExactly(2L, 3L);
      assertThat(afterAll).isEqualTo(-1L);
    }
  }

  @Test
  void processDelayVisitorCanStopConsumption() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var delayed = store.delayedRepository();
      store.runInTransaction(
          () -> {
            delayed.save(1L, delayedRecord(1L, 100L));
            delayed.save(2L, delayedRecord(2L, 100L));
          });
      final var visits = new AtomicInteger();
      final var nextDueDate =
          store.callInTransaction(
              () ->
                  delayed.processDelayBefore(
                      500L,
                      record -> {
                        visits.incrementAndGet();
                        return false;
                      }));
      assertThat(visits.get()).isEqualTo(1);
      assertThat(nextDueDate).isEqualTo(100L);
      // 数据未被消费，仍然可读
      assertThat(delayed.getDispatchDelayed(2L)).isNotNull();
    }
  }

  @Test
  void shouldManageNodeOrdinals() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var nodeOrdinal = store.nodeOrdinalRepository();
      store.runInTransaction(
          () -> nodeOrdinal.save(new NodeOrdinalMetaRecord().setVersion(1).setCreateTime(1_000L)));
      assertThat(store.callInTransaction(() -> nodeOrdinal.getNodeOrdinalMeta().getVersion())).isEqualTo(1);
      store.runInTransaction(
          () -> nodeOrdinal.update(new NodeOrdinalMetaRecord().setVersion(2).setUpdateTime(2_000L)));
      assertThat(store.callInTransaction(() -> nodeOrdinal.getNodeOrdinalMeta().getVersion())).isEqualTo(2);
      store.runInTransaction(
          () -> nodeOrdinal.applied(new NodeOrdinalRecord().setMemberId("node-1").setNodeOrdinal(7)));
      final var readNode = store.callInTransaction(() -> nodeOrdinal.getNodeOrdinal("node-1"));
      assertThat(readNode).isNotNull();
      assertThat(readNode.getNodeOrdinal()).isEqualTo(7);
      assertThat(nodeOrdinal.getNodeOrdinal("no-such-node")).isNull();
    }
  }

  @Test
  void shouldExposeAllDomainAccessors() {
    try (var store = SqliteAdminStore.open(directory)) {
      assertThat(store.getAppliers()).isNotNull();
      assertThat(store.adminRepository()).isNotNull();
      assertThat(store.businessRepository()).isNotNull();
      assertThat(store.delayedRepository()).isNotNull();
      assertThat(store.keyRepository()).isNotNull();
      assertThat(store.positionRepository()).isNotNull();
      assertThat(store.nodeOrdinalRepository()).isNotNull();
      assertThat(store.partitionShardRepository()).isNotNull();
    }
  }

  @Test
  void shouldListPartitionShardsWrittenThroughApplier() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var partitionShard = store.partitionShardRepository();
      assertThat(partitionShard.getPartitionShards()).isEmpty();
      final var record =
          new PartitionShardRecord().setPartitionGroup("test-group").setPartitionId(1).setShardId(7);
      store.runInTransaction(
          () ->
              store
                  .getAppliers()
                  .applyState(
                      1L,
                      AdminValueType.PARTITION_SHARD,
                      AdminValueLifeCycle.fromProtocolValue(
                          AdminValueType.PARTITION_SHARD, (short) 2),
                      record));
      final List<PartitionShardRecord> shards = partitionShard.getPartitionShards();
      assertThat(shards).hasSize(1);
      assertThat(shards.get(0).getPartitionGroup()).isEqualTo("test-group");
      assertThat(shards.get(0).getPartitionId()).isEqualTo(1);
      assertThat(shards.get(0).getShardId()).isEqualTo(7);
      assertThat(partitionShard.getPartitionShard("test-group", 1)).isNotNull();
    }
  }

  @Test
  void shouldPersistBusinessPlanTerminalStateAndReleaseSingleSlot() {
    try (var store = SqliteAdminStore.open(directory)) {
      applyBusinessPlanLifecycle(store, 1L, DispatchPlanState.SUCCEED);
      // 回归核心：完结计划终态必须落库——否则单槽闸门（getDispatchPlans + 终态判定）永久误拒后续调度
      final var plansAfterFirst = store.businessRepository().getDispatchPlans();
      assertThat(plansAfterFirst)
          .extracting(BusinessDispatchPlanRecord::getDispatchState)
          .containsExactly(DispatchPlanState.SUCCEED);
      // -1 = 最新计划：查询 API（businessDispatchQuery）从此可见
      final var latestAfterFirst = store.businessRepository().getDispatchPlan(-1L);
      assertThat(latestAfterFirst).isNotNull();
      assertThat(latestAfterFirst.getDispatchPlanId()).isEqualTo(1L);
      assertThat(latestAfterFirst.getDispatchState()).isEqualTo(DispatchPlanState.SUCCEED);
    }
  }

  @Test
  void shouldGcPredecessorPlanOnNextCompletionAndStayIdempotent() {
    try (var store = SqliteAdminStore.open(directory)) {
      applyBusinessPlanLifecycle(store, 1L, DispatchPlanState.SUCCEED);
      applyBusinessPlanLifecycle(store, 2L, DispatchPlanState.SUCCEED);
      // 前任计划 #1 及其明细被 GC；最新计划 #2 保留且终态可查
      assertThat(store.businessRepository().getDispatchPlan(1L)).isNull();
      assertThat(store.businessRepository().getDispatchPlanExecution(1L, 11L)).isNull();
      final var latest = store.businessRepository().getDispatchPlan(-1L);
      assertThat(latest.getDispatchPlanId()).isEqualTo(2L);
      assertThat(latest.getDispatchState()).isEqualTo(DispatchPlanState.SUCCEED);
      assertThat(latest.executionPlan()).hasSize(1);
      // 完结事件重放幂等：指针已指向当前计划时不自删，记录仍在且终态不变
      applyBusinessPlanState(
          store,
          2L,
          DispatchPlanState.SUCCEED,
          BusinessDispatchPlanLifeCycle.COMPLETED.getValueState());
      final var replayed = store.businessRepository().getDispatchPlan(2L);
      assertThat(replayed).isNotNull();
      assertThat(replayed.getDispatchState()).isEqualTo(DispatchPlanState.SUCCEED);
    }
  }

  @Test
  void shouldPersistFailedPlanTerminalState() {
    try (var store = SqliteAdminStore.open(directory)) {
      applyBusinessPlanLifecycle(store, 5L, DispatchPlanState.FAILED);
      // FAILED 与 COMPLETED 共用 dispatchPlanComplete：失败终态同样必须落库，否则僵尸占坑
      final var latest = store.businessRepository().getDispatchPlan(-1L);
      assertThat(latest).isNotNull();
      assertThat(latest.getDispatchState()).isEqualTo(DispatchPlanState.FAILED);
    }
  }

  @Test
  void failedExecutionReregistersAtChainHeadUntilTerminal() {
    try (var store = SqliteAdminStore.open(directory)) {
      // 回归（扩容 #36 形态）：失败待重试（值态 WAIT）必须回到 in_order 队头，
      // getNext 仍取到失败执行；终态 FAILED 值不回队，getNext 放行后继。
      final long planId = 3L;
      final var plan = new BusinessDispatchPlanRecord();
      plan.setDispatchPlanId(planId);
      plan.setDispatchPlanType(BusinessDispatchType.CHANGE_PARTITION);
      plan.setDispatchState(DispatchPlanState.EXECUTED);
      plan.setApplyPlan(true);
      plan.setInitialize(true);
      plan.setExpectPartitionsCount(3);
      plan.setExpectReplicationFactor(1);
      for (int order = 0; order < 2; order++) {
        final var execution = new BusinessDispatchPlanExecutionRecord();
        execution.setDispatchPlanId(planId);
        execution.setDispatchPlanExecutionId(planId * 10 + order);
        execution.setExecutionOrder(order);
        execution.setDispatchExecutionState(DispatchExecutionState.WAIT);
        BufferUtil.copyInto(execution, plan.executionPlan().add());
      }
      store.runInTransaction(
          () ->
              store
                  .getAppliers()
                  .applyState(
                      planId,
                      AdminValueType.BUSINESS_DISPATCH,
                      AdminValueLifeCycle.fromProtocolValue(
                          AdminValueType.BUSINESS_DISPATCH,
                          BusinessDispatchPlanLifeCycle.PLAN_CREATED.getValueState()),
                      plan));
      final var business = store.businessRepository();
      // 派发（order 0）：EXECUTED 出队
      applyExecutionLifecycle(
          store,
          planId * 10,
          business
              .getDispatchPlanExecution(planId, planId * 10)
              .setDispatchExecutionState(DispatchExecutionState.EXECUTED),
          BusinessDispatchPlanExecutionLifeCycle.EXECUTED);
      // 失败待重试（处理器已把值态回退 WAIT）：FAILED 事件回插队头，链头仍是 order 0
      applyExecutionLifecycle(
          store,
          planId * 10,
          business
              .getDispatchPlanExecution(planId, planId * 10)
              .setDispatchExecutionState(DispatchExecutionState.WAIT),
          BusinessDispatchPlanExecutionLifeCycle.FAILED);
      final var retrying = business.getNextDispatchPlanExecution(planId);
      assertThat(retrying).isNotNull();
      assertThat(retrying.getExecutionOrder()).isZero();
      // 同一执行终态落定（值态 FAILED）：不再回插，getNext 放行 order 1
      applyExecutionLifecycle(
          store,
          planId * 10,
          business
              .getDispatchPlanExecution(planId, planId * 10)
              .setDispatchExecutionState(DispatchExecutionState.FAILED),
          BusinessDispatchPlanExecutionLifeCycle.FAILED);
      final var next = business.getNextDispatchPlanExecution(planId);
      assertThat(next).isNotNull();
      assertThat(next.getExecutionOrder()).isEqualTo(1);
    }
  }

  @Test
  void replayingSameApplierSequenceProducesIdenticalLogicalState() throws Exception {
    // 确定性回归：同一 applier 序列在两个库上重放，逐表逐行摘要必须一致——
    // Raft 各成员重放同一日志必须收敛到同一状态机状态（SQLite 物化视图）
    try (var primary = SqliteAdminStore.open(directory.resolve("primary"));
        var twin = SqliteAdminStore.open(directory.resolve("twin"))) {
      driveRepresentativeSequence(primary);
      driveRepresentativeSequence(twin);
      final List<String> tables =
          primary
              .jdbc()
              .query(
                  "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
                      + " ORDER BY name",
                  (rs, rowNum) -> rs.getString(1));
      for (final String table : tables) {
        assertThat(HexFormat.of().formatHex(tableDigest(twin, table)))
            .as("table %s must converge", table)
            .isEqualTo(HexFormat.of().formatHex(tableDigest(primary, table)));
      }
      // 快照通道可用：VACUUM INTO 产出单文件副本
      final var snapshotFile = directory.resolve("snapshot.db");
      twin.snapshotInto(snapshotFile);
      assertThat(Files.exists(snapshotFile)).isTrue();
      assertThat(Files.size(snapshotFile)).isPositive();
    }
  }

  /** 单表逐行（按 rowid 序）摘要：BLOB 列按字节十六进制取值（身份哈希非内容）。 */
  private byte[] tableDigest(final SqliteAdminStore store, final String table) throws Exception {
    final var digest = MessageDigest.getInstance("SHA-256");
    store
        .jdbc()
        .query(
            "SELECT * FROM \"" + table + "\" ORDER BY rowid",
            rs -> {
              final var meta = rs.getMetaData();
              final var columns = meta.getColumnCount();
              final var row = new StringBuilder(table).append(':');
              for (int column = 1; column <= columns; column++) {
                final var value = rs.getObject(column);
                row.append(meta.getColumnName(column)).append('=');
                if (value instanceof byte[] bytes) {
                  row.append(HexFormat.of().formatHex(bytes));
                } else {
                  row.append(value);
                }
                row.append('|');
              }
              digest.update(row.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            });
    return digest.digest();
  }

  /** 覆盖多域写入路径的代表性序列（计划/明细/延迟/序号/分片/键/位置）。 */
  private void driveRepresentativeSequence(final SqliteAdminStore store) {
    applyBusinessPlanLifecycle(store, 1L, DispatchPlanState.SUCCEED);
    applyBusinessPlanLifecycle(store, 2L, DispatchPlanState.SUCCEED);
    store.runInTransaction(
        () -> {
          store.delayedRepository().save(1L, delayedRecord(1L, 100L));
          store.delayedRepository().save(2L, delayedRecord(2L, 200L));
          store.nodeOrdinalRepository().save(new NodeOrdinalMetaRecord().setVersion(1).setCreateTime(1L));
          store.nodeOrdinalRepository().applied(new NodeOrdinalRecord().setMemberId("node-1").setNodeOrdinal(7));
          store.keyRepository().nextKey();
          store.keyRepository().setKeyIfHigher(9_001L);
          store.positionRepository().markAsProcessed(42L);
        });
  }

  /** 业务计划全生命周期（PLAN_CREATED → EXECUTED → 终态）经 applier 通道落库，终态选 SUCCEED/FAILED */
  private void applyBusinessPlanLifecycle(
      final SqliteAdminStore store, final long planId, final DispatchPlanState terminalState) {
    applyBusinessPlanState(
        store, planId, DispatchPlanState.UNKNOW,
        BusinessDispatchPlanLifeCycle.PLAN_CREATED.getValueState());
    applyBusinessPlanState(
        store, planId, DispatchPlanState.EXECUTED,
        BusinessDispatchPlanLifeCycle.EXECUTED.getValueState());
    final short terminalLifeCycle =
        terminalState == DispatchPlanState.FAILED
            ? BusinessDispatchPlanLifeCycle.FAILED.getValueState()
            : BusinessDispatchPlanLifeCycle.COMPLETED.getValueState();
    applyBusinessPlanState(store, planId, terminalState, terminalLifeCycle);
  }

  private void applyBusinessPlanState(
      final SqliteAdminStore store, final long planId, final DispatchPlanState state,
      final short lifeCycleState) {
    final var plan = new BusinessDispatchPlanRecord();
    plan.setDispatchPlanId(planId);
    plan.setDispatchPlanType(BusinessDispatchType.CHANGE_PARTITION);
    plan.setDispatchState(state);
    plan.setApplyPlan(true);
    plan.setInitialize(true);
    plan.setExpectPartitionsCount(2);
    plan.setExpectReplicationFactor(1);
    final var execution = new BusinessDispatchPlanExecutionRecord();
    execution.setDispatchPlanId(planId);
    execution.setDispatchPlanExecutionId(planId * 10 + 1);
    execution.setExecutionOrder(0);
    BufferUtil.copyInto(execution, plan.executionPlan().add());
    store.runInTransaction(
        () ->
            store
                .getAppliers()
                .applyState(
                    planId,
                    AdminValueType.BUSINESS_DISPATCH,
                    AdminValueLifeCycle.fromProtocolValue(
                        AdminValueType.BUSINESS_DISPATCH, lifeCycleState),
                    plan));
  }

  /** 经 applier 通道驱动执行明细生命周期落库。 */
  private void applyExecutionLifecycle(
      final SqliteAdminStore store,
      final long executionId,
      final BusinessDispatchPlanExecutionRecord execution,
      final BusinessDispatchPlanExecutionLifeCycle lifeCycle) {
    store.runInTransaction(
        () ->
            store
                .getAppliers()
                .applyState(
                    executionId,
                    AdminValueType.BUSINESS_DISPATCH_EXECUTION,
                    AdminValueLifeCycle.fromProtocolValue(
                        AdminValueType.BUSINESS_DISPATCH_EXECUTION, lifeCycle.getValueState()),
                    execution));
  }

  private static DelayedRecord delayedRecord(final long delayedId, final long dueDate) {
    return new DelayedRecord()
        .setDelayedId(delayedId)
        .setDueDate(dueDate)
        .setDispatchPlanId(1L)
        .setDispatchPlanExecutionId(delayedId * 10)
        .setPartitionType(PartitionType.BUSINESS)
        .setDelayedType(DelayedType.BUSINESS_EXECUTION);
  }
}
