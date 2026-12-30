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
package com.anyilanxin.orcheng.cluster.dispatch.processor;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.ADMIN_RAFT_GROUP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminClusterMetaLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedLifeCycle;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 管理面链式推进的批原子性验证：成功事件与后继推进命令必须同批落日志（单事务单次 append）——批后崩溃不产生"事件已到、链断"的半状态；
 * 下发明细的 EXECUTED 事件与看门狗注册事件同批。
 *
 * @author zxuanhong
 * @since 2026.12
 */
class AdminDispatchChainBatchAtomicityTest {
  @TempDir Path directory;

  private AdminDispatchMachineHarness.Env env;

  @BeforeEach
  void setUp() {
    final var membership = mock(ClusterMembershipService.class);
    when(membership.getMemberIds(anyString())).thenReturn(java.util.Set
        .of(com.anyilanxin.orcheng.cluster.cluster.MemberId.from("m1"),
            com.anyilanxin.orcheng.cluster.cluster.MemberId.from("m2"),
            com.anyilanxin.orcheng.cluster.cluster.MemberId.from("m3")));
    final var topology = mock(ClusterTopologyService.class);
    when(topology.getPartitionLeader(any(PartitionId.class)))
        .thenReturn(com.anyilanxin.orcheng.cluster.cluster.MemberId.from("m1"));
    env = new AdminDispatchMachineHarness.Env(membership, topology);
  }

  private static void seedClusterMeta(final AdminDispatchMachineHarness harness) {
    final var partition = new PartitionInfoMetaRecord().setPartitionGroup(ADMIN_RAFT_GROUP)
        .setPartitionId(1);
    partition.members().add().setMemberId("m1");
    harness.invoke(AdminClusterMetaLifeCycle.UPDATING, -1L, -1L,
        new AdminClusterMetaRecord().setMeta(partition).setCurrentReplicationFactor(1)
            .setReplicationFactor(1).setVersion(1).setCreateTime(0L));
    harness.drain();
  }

  private static AdminDispatchPlanExecutionRecord ack(final long planId, final long executionId) {
    return new AdminDispatchPlanExecutionRecord().setDispatchPlanId(planId)
        .setDispatchPlanExecutionId(executionId)
        .setDispatchExecutionState(DispatchExecutionState.SUCCEED);
  }

  @Test
  void succeedEventAndNextCommandShareOneBatch() throws IOException {
    try (var h = new AdminDispatchMachineHarness(directory, env)) {
      seedClusterMeta(h);
      h.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 1L,
          new AdminDispatchPlanRecord().setExpectReplicationFactor(3));
      h.drain();
      final var plan = h.admin.getDispatchPlan();
      final long planId = plan.getDispatchPlanId();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();
      final long exec1 = plan.executionPlan().get(1).getDispatchPlanExecutionId();

      h.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 2L, ack(planId, exec0));
      h.drain();

      final int succeedBatch = batchOfEvent(h, AdminDispatchPlanExecutionLifeCycle.SUCCEED, exec0)
          .orElseThrow(() -> new AssertionError("缺少成功事件"));
      final int nextBatch = batchOfCommand(h,
          AdminDispatchPlanExecutionLifeCycle.EXECUTING, exec1)
              .orElseThrow(() -> new AssertionError("缺少后继派发命令"));
      assertEquals(succeedBatch, nextBatch, "成功事件与后继派发命令必须同批落日志（链不可半断）");
    }
  }

  @Test
  void lastSucceedEventAndCompletingCommandShareOneBatch() throws IOException {
    try (var h = new AdminDispatchMachineHarness(directory, env)) {
      seedClusterMeta(h);
      h.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 1L,
          new AdminDispatchPlanRecord().setExpectReplicationFactor(3));
      h.drain();
      final var plan = h.admin.getDispatchPlan();
      final long planId = plan.getDispatchPlanId();
      for (final var execution : plan.executionPlan()) {
        final long executionId = execution.getDispatchPlanExecutionId();
        h.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, executionId, 2L,
            ack(planId, executionId));
        h.drain();
      }

      final long lastExecutionId = plan.executionPlan().get(1).getDispatchPlanExecutionId();
      final int succeedBatch = batchOfEvent(h, AdminDispatchPlanExecutionLifeCycle.SUCCEED,
          lastExecutionId).orElseThrow(() -> new AssertionError("缺少成功事件"));
      final int completingBatch = batchOfCommand(h, AdminDispatchPlanLifeCycle.COMPLETING, planId)
          .orElseThrow(() -> new AssertionError("缺少完结命令"));
      assertEquals(succeedBatch, completingBatch, "末条成功事件与完结命令必须同批落日志");
    }
  }

  @Test
  void executedEventAndWatchdogRegistrationShareOneBatch() throws IOException {
    try (var h = new AdminDispatchMachineHarness(directory, env)) {
      seedClusterMeta(h);
      h.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 1L,
          new AdminDispatchPlanRecord().setExpectReplicationFactor(2));
      h.drain();
      final var plan = h.admin.getDispatchPlan();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();

      // 首条明细下发的处理轮内：EXECUTED 事件 + 看门狗 CREATED 事件同批（崩溃后要么都在、要么都不在）
      final int executedBatch = batchOfEvent(h, AdminDispatchPlanExecutionLifeCycle.EXECUTED,
          exec0).orElseThrow(() -> new AssertionError("缺少执行中事件"));
      final var watchdogBatch = h.log().stream()
          .filter(e -> e.event() && e.lifeCycle() == DelayedLifeCycle.CREATED).findFirst()
          .orElseThrow(() -> new AssertionError("缺少看门狗注册事件")).batch();
      assertEquals(executedBatch, watchdogBatch, "EXECUTED 事件与看门狗注册必须同批落日志");
    }
  }

  private static Optional<Integer> batchOfEvent(final AdminDispatchMachineHarness harness,
      final AdminValueLifeCycle lifeCycle, final long key) {
    return harness.log().stream()
        .filter(e -> e.event() && e.lifeCycle() == lifeCycle && e.key() == key)
        .map(AdminDispatchMachineHarness.Entry::batch).findFirst();
  }

  private static Optional<Integer> batchOfCommand(final AdminDispatchMachineHarness harness,
      final AdminValueLifeCycle lifeCycle, final long key) {
    return harness.log().stream()
        .filter(e -> !e.event() && e.lifeCycle() == lifeCycle && e.key() == key)
        .map(AdminDispatchMachineHarness.Entry::batch).findFirst();
  }
}
