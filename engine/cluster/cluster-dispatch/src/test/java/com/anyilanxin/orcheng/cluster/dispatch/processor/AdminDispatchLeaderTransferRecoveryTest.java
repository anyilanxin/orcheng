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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminClusterMetaLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionMemberMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 管理面调度计划执行中 leader 转移的闭环验证：计划/明细状态物化于日志（EVENT 重放重建），转移窗口丢失的 ack 由持久化看门狗到期重下发补齐，
 * 成员幂等重执行后计划继续推进；单槽闸门与终态守卫在转移后语义不变。
 *
 * @author zxuanhong
 * @since 2026.12
 */
class AdminDispatchLeaderTransferRecoveryTest {
  @TempDir Path directory;

  private AdminDispatchMachineHarness.Env env;

  @BeforeEach
  void setUp() {
    final var membership = mock(ClusterMembershipService.class);
    when(membership.getMemberIds(anyString()))
        .thenReturn(Set.of(member("m1"), member("m2"), member("m3")));
    final var topology = mock(ClusterTopologyService.class);
    when(topology.getPartitionLeader(any(PartitionId.class))).thenReturn(member("m1"));
    env = new AdminDispatchMachineHarness.Env(membership, topology);
  }

  private static com.anyilanxin.orcheng.cluster.cluster.MemberId member(final String id) {
    return com.anyilanxin.orcheng.cluster.cluster.MemberId.from(id);
  }

  private static void seedClusterMeta(final AdminDispatchMachineHarness harness,
      final String... memberIds) {
    final var partition = new PartitionInfoMetaRecord().setPartitionGroup(ADMIN_RAFT_GROUP)
        .setPartitionId(1);
    for (final String memberId : memberIds) {
      partition.members().add().setMemberId(memberId);
    }
    // 种子走 UPDATING 命令（事件落日志）：leader 转移重放后新 leader 才有元数据
    harness.invoke(AdminClusterMetaLifeCycle.UPDATING, -1L, -1L,
        new AdminClusterMetaRecord().setMeta(partition)
            .setCurrentReplicationFactor(memberIds.length)
            .setReplicationFactor(memberIds.length).setVersion(1).setCreateTime(0L));
    harness.drain();
  }

  private static AdminDispatchPlanExecutionRecord ack(final long planId, final long executionId,
      final DispatchExecutionState state) {
    return new AdminDispatchPlanExecutionRecord().setDispatchPlanId(planId)
        .setDispatchPlanExecutionId(executionId).setDispatchExecutionState(state);
  }

  /** 驱动副本变更到计划执行中（首条明细已下发未 ack） */
  private AdminDispatchPlanRecord driveToMidPlan(final AdminDispatchMachineHarness harness)
      throws IOException {
    seedClusterMeta(harness, "m1");
    harness.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 1L,
        new AdminDispatchPlanRecord().setExpectReplicationFactor(3));
    harness.drain();
    final var plan = harness.admin.getDispatchPlan();
    assertNotNull(plan, "计划应已生成");
    assertEquals(DispatchPlanState.EXECUTED, plan.getDispatchState(), "计划应处于执行中");
    assertEquals(2, plan.executionPlan().size(), "1→3 副本应生成两条 JOIN 明细");
    assertEquals(1, harness.sends.size(), "首条明细应已下发");
    return plan;
  }

  @Test
  void leaderTransferMidPlanRecoversThroughWatchdog() throws IOException {
    try (var h1 = new AdminDispatchMachineHarness(directory.resolve("leader1"), env)) {
      final var plan = driveToMidPlan(h1);
      final long planId = plan.getDispatchPlanId();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();
      final long exec1 = plan.executionPlan().get(1).getDispatchPlanExecutionId();
      final long watchdog = h1.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0);

      // leader 转移：新 leader 从日志 EVENT 重放重建状态
      try (var h2 = h1.recovered(directory.resolve("leader2"))) {
        final var recovered = h2.admin.getDispatchPlan();
        assertEquals(DispatchPlanState.EXECUTED, recovered.getDispatchState(), "转移后计划态完整");
        assertEquals(DispatchExecutionState.EXECUTED,
            h2.admin.getDispatchPlanExecution(exec0).getDispatchExecutionState(),
            "转移后在途明细保持执行中");

        // 转移窗口 ack 丢失（不投递）——看门狗到期重下发（h2 零下发过，重投即首次）
        h2.fireDelayed(watchdog);
        assertEquals(1, h2.sends.size(), "看门狗应重下发在途明细");
        assertEquals(exec0, h2.sends.get(0).getDispatchPlanExecutionId(), "重投的是同一明细");

        // 成员幂等重执行后 ack 回流新 leader，计划继续推进至完成
        h2.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 2L,
            ack(planId, exec0, DispatchExecutionState.SUCCEED));
        h2.drain();
        assertEquals(2, h2.sends.size(), "首条成功后应派发第二条");
        h2.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec1, 3L,
            ack(planId, exec1, DispatchExecutionState.SUCCEED));
        h2.drain();

        assertEquals(DispatchPlanState.SUCCEED, h2.admin.getDispatchPlan().getDispatchState(),
            "计划应完成");
        final var meta = h2.admin.getClusterMeta();
        assertEquals(3, meta.getCurrentReplicationFactor(), "元数据副本数应为 3");
        final Set<String> members = new HashSet<>();
        for (final PartitionMemberMetaRecord row : meta.getMeta().members()) {
          members.add(row.getMemberId());
        }
        assertEquals(Set.of("m1", "m2", "m3"), members, "终态拓扑应含全部三成员");
      }
    }
  }

  @Test
  void repeatedWatchdogBeforeAckDoesNotDoubleAdvance() throws IOException {
    try (var h1 = new AdminDispatchMachineHarness(directory.resolve("leader1"), env)) {
      final var plan = driveToMidPlan(h1);
      final long planId = plan.getDispatchPlanId();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();
      final long exec1 = plan.executionPlan().get(1).getDispatchPlanExecutionId();
      final long watchdog = h1.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0);

      try (var h2 = h1.recovered(directory.resolve("leader2"))) {
        // 看门狗连续两次到期（ack 一直未回）：TRIGGERED 即删行，第二次到期是重下发时注册的新看门狗——
        // 只重投同一明细，不越级派发后继
        h2.fireDelayed(watchdog);
        assertEquals(1, h2.sends.size(), "首次到期重投链头明细");
        final long secondWatchdog = h2.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0);
        h2.fireDelayed(secondWatchdog);
        assertEquals(2, h2.sends.size(), "两次到期两次重投");
        assertEquals(exec0, h2.sends.get(1).getDispatchPlanExecutionId(), "重投仍是链头明细");
        assertEquals(DispatchExecutionState.EXECUTED,
            h2.admin.getDispatchPlanExecution(exec0).getDispatchExecutionState());

        // ack 最终回流：一次推进一条
        h2.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 2L,
            ack(planId, exec0, DispatchExecutionState.SUCCEED));
        h2.drain();
        assertEquals(3, h2.sends.size(), "成功 ack 后恰派发一条后继");
        assertEquals(exec1, h2.sends.get(2).getDispatchPlanExecutionId());
      }
    }
  }

  @Test
  void singleSlotGateSurvivesLeaderTransfer() throws IOException {
    try (var h1 = new AdminDispatchMachineHarness(directory.resolve("leader1"), env)) {
      driveToMidPlan(h1);
      final long watchdog = h1.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0);
      try (var h2 = h1.recovered(directory.resolve("leader2"))) {
        // 转移后计划仍在途：单槽闸门应拒绝新调度
        h2.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 9L,
            new AdminDispatchPlanRecord().setExpectReplicationFactor(2));
        h2.drain();
        assertEquals(1, h2.errorResponses.size(), "执行中应被单槽闸门拒绝");
        assertEquals(1, countCommands(h2, AdminDispatchPlanLifeCycle.PLAN_CREATING),
            "拒绝时不应再生成新计划命令");

        // 完成后闸门放开
        final var plan = h2.admin.getDispatchPlan();
        final long planId = plan.getDispatchPlanId();
        h2.fireDelayed(watchdog);
        for (final var execution : plan.executionPlan()) {
          h2.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE,
              execution.getDispatchPlanExecutionId(), 10L,
              ack(planId, execution.getDispatchPlanExecutionId(),
                  DispatchExecutionState.SUCCEED));
          h2.drain();
        }
        assertEquals(DispatchPlanState.SUCCEED, h2.admin.getDispatchPlan().getDispatchState());

        h2.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 11L,
            new AdminDispatchPlanRecord().setExpectReplicationFactor(2));
        h2.drain();
        assertEquals(1, h2.errorResponses.size(), "完结后新调度应被接受");
        assertEquals(2, countCommands(h2, AdminDispatchPlanLifeCycle.PLAN_CREATING),
            "完结后应生成新计划命令");
      }
    }
  }

  @Test
  void staleExecutingCommandSkipsTerminalExecution() throws IOException {
    try (var h1 = new AdminDispatchMachineHarness(directory.resolve("leader1"), env)) {
      final var plan = driveToMidPlan(h1);
      final long planId = plan.getDispatchPlanId();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();

      // 首条成功（终态）后，滞留的 EXECUTING 重下发命令才被处理（ack 与看门狗重下发的在途竞态）
      h1.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 2L,
          ack(planId, exec0, DispatchExecutionState.SUCCEED));
      h1.drain();
      final int sendsBefore = h1.sends.size();
      final var stale = h1.admin.getDispatchPlanExecution(exec0);
      h1.invoke(AdminDispatchPlanExecutionLifeCycle.EXECUTING, exec0, 3L, stale);
      h1.drain();

      assertEquals(DispatchExecutionState.SUCCEED,
          h1.admin.getDispatchPlanExecution(exec0).getDispatchExecutionState(),
          "终态不得被 EXECUTED 事件打回执行中");
      assertEquals(sendsBefore, h1.sends.size(), "终态明细不应重复下发");
      assertEquals(1, countEvents(h1, AdminDispatchPlanExecutionLifeCycle.EXECUTED, exec0),
          "EXECUTED 事件只应有一条（守卫拦下重复处理）");
    }
  }

  private static long countCommands(final AdminDispatchMachineHarness harness,
      final AdminDispatchPlanLifeCycle lifeCycle) {
    return harness.log().stream()
        .filter(e -> !e.event() && e.lifeCycle() == lifeCycle).count();
  }

  private static long countEvents(final AdminDispatchMachineHarness harness,
      final AdminDispatchPlanExecutionLifeCycle lifeCycle, final long key) {
    return harness.log().stream()
        .filter(e -> e.event() && e.lifeCycle() == lifeCycle && e.key() == key).count();
  }
}
