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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.MemberId;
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
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 管理面副本增减全链回归：扩容（JOIN 补足）、缩容（Leader 永不移除）、成员池不足延迟等待与续跑、失败 ack 回退链头延迟重试。
 *
 * @author zxuanhong
 * @since 2026.12
 */
class AdminDispatchReplicationFullChainTest {
  @TempDir Path directory;

  private AdminDispatchMachineHarness harness(final String... memberIds) throws IOException {
    final var membership = mock(ClusterMembershipService.class);
    when(membership.getMemberIds(anyString())).thenReturn(memberSet(memberIds));
    final var topology = mock(ClusterTopologyService.class);
    when(topology.getPartitionLeader(any(PartitionId.class))).thenReturn(MemberId.from("m1"));
    return new AdminDispatchMachineHarness(directory.resolve("h-" + System.nanoTime()),
        new AdminDispatchMachineHarness.Env(membership, topology));
  }

  private static Set<MemberId> memberSet(final String... ids) {
    final Set<MemberId> members = new HashSet<>();
    for (final String id : ids) {
      members.add(MemberId.from(id));
    }
    return members;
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

  private static void submit(final AdminDispatchMachineHarness harness, final int expectRf) {
    harness.invoke(AdminDispatchPlanLifeCycle.CHANGE_REPLICATION, -1L, 1L,
        new AdminDispatchPlanRecord().setExpectReplicationFactor(expectRf));
    harness.drain();
  }

  private static void ackAll(final AdminDispatchMachineHarness harness,
      final AdminDispatchPlanRecord plan) {
    final long planId = plan.getDispatchPlanId();
    for (final var execution : plan.executionPlan()) {
      final long executionId = execution.getDispatchPlanExecutionId();
      harness.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, executionId, 2L,
          ack(planId, executionId, DispatchExecutionState.SUCCEED));
      harness.drain();
    }
  }

  @Test
  void expandReplicationRunsJoinsToCompletion() throws IOException {
    try (var h = harness("m1", "m2", "m3")) {
      seedClusterMeta(h, "m1");
      submit(h, 3);
      final var plan = h.admin.getDispatchPlan();
      assertEquals(2, plan.executionPlan().size(), "1→3 应补足两条 JOIN");
      for (final var execution : plan.executionPlan()) {
        assertEquals(PartitionExecutionType.JOIN, execution.getExecutionType());
      }
      ackAll(h, plan);

      assertEquals(DispatchPlanState.SUCCEED, h.admin.getDispatchPlan().getDispatchState());
      assertEquals(3, h.admin.getClusterMeta().getCurrentReplicationFactor());
      final Set<String> members = new HashSet<>();
      for (final PartitionMemberMetaRecord row : h.admin.getClusterMeta().getMeta().members()) {
        members.add(row.getMemberId());
      }
      assertEquals(Set.of("m1", "m2", "m3"), members);
    }
  }

  @Test
  void shrinkReplicationNeverRemovesLeader() throws IOException {
    try (var h = harness("m1", "m2", "m3")) {
      seedClusterMeta(h, "m1", "m2", "m3");
      submit(h, 1);
      final var plan = h.admin.getDispatchPlan();
      assertEquals(2, plan.executionPlan().size(), "3→1 应剔除两条 LEAVE");
      final Set<String> leaved = new HashSet<>();
      for (final var execution : plan.executionPlan()) {
        assertEquals(PartitionExecutionType.LEAVE, execution.getExecutionType());
        leaved.add(execution.getDispatchMemberId());
      }
      assertEquals(Set.of("m2", "m3"), leaved, "仅剔除非 Leader 成员（m1 是 Leader 永不移除）");
      ackAll(h, plan);

      assertEquals(DispatchPlanState.SUCCEED, h.admin.getDispatchPlan().getDispatchState());
      final Set<String> members = new HashSet<>();
      for (final PartitionMemberMetaRecord row : h.admin.getClusterMeta().getMeta().members()) {
        members.add(row.getMemberId());
      }
      assertEquals(Set.of("m1"), members, "终态只剩 Leader");
    }
  }

  @Test
  void insufficientPoolWaitsDelayedThenResumes() throws IOException {
    final var membership = mock(ClusterMembershipService.class);
    when(membership.getMemberIds(anyString())).thenReturn(memberSet("m1"));
    final var topology = mock(ClusterTopologyService.class);
    when(topology.getPartitionLeader(any(PartitionId.class))).thenReturn(MemberId.from("m1"));
    final var env = new AdminDispatchMachineHarness.Env(membership, topology);
    try (var h = new AdminDispatchMachineHarness(
        directory.resolve("delayed-" + System.nanoTime()), env)) {
      seedClusterMeta(h, "m1");
      submit(h, 3);

      final var plan = h.admin.getDispatchPlan();
      assertEquals(DispatchPlanState.PLAN_DELAYED, plan.getDispatchState(), "成员不足应进入延迟等待");
      assertEquals(1, h.pendingDelayedIds(DelayedType.ADMIN_PLAN).size(), "应注册计划级延迟任务");
      assertTrue(h.sends.isEmpty(), "延迟期不产生执行下发");

      // 成员加入后延迟触发续跑
      when(membership.getMemberIds(anyString())).thenReturn(memberSet("m1", "m2", "m3"));
      h.fireDelayed(h.pendingDelayedIds(DelayedType.ADMIN_PLAN).get(0));
      assertEquals(DispatchPlanState.EXECUTED, h.admin.getDispatchPlan().getDispatchState(),
          "成员满足后计划应续跑进入执行");
      assertEquals(1, h.sends.size(), "续跑后应下发首条明细");
    }
  }

  /**
   * 查询/展示读的是计划内嵌执行数组（AdminQueryApiProcessor copyInto 整帧拷贝、webapp 逐条映射 state）：
   * 组装必须按快照序叠加明细行实时状态——曾只读创建时快照，明细永远停在 WAIT（webapp 调度进度恒 0/2）。
   */
  @Test
  void embeddedExecutionArrayReflectsLiveStatesForQueryDisplay() throws IOException {
    try (var h = harness("m1", "m2", "m3")) {
      seedClusterMeta(h, "m1");
      submit(h, 3);
      var plan = h.admin.getDispatchPlan();
      assertEquals(DispatchExecutionState.EXECUTED,
          plan.executionPlan().get(0).getDispatchExecutionState(), "在途首条应为 EXECUTED");
      assertEquals(DispatchExecutionState.WAIT,
          plan.executionPlan().get(1).getDispatchExecutionState(), "未开始次条应为 WAIT");

      ackAll(h, plan);
      plan = h.admin.getDispatchPlan();
      for (final var execution : plan.executionPlan()) {
        assertEquals(DispatchExecutionState.SUCCEED, execution.getDispatchExecutionState(),
            "终态后内嵌数组必须随明细行收敛到 SUCCEED（进度条数据源）");
      }
    }
  }

  @Test
  void failedAckFallsBackToChainHeadAndRetries() throws IOException {
    try (var h = harness("m1", "m2", "m3")) {
      seedClusterMeta(h, "m1");
      submit(h, 3);
      final var plan = h.admin.getDispatchPlan();
      final long planId = plan.getDispatchPlanId();
      final long exec0 = plan.executionPlan().get(0).getDispatchPlanExecutionId();
      final long exec1 = plan.executionPlan().get(1).getDispatchPlanExecutionId();
      assertEquals(1, h.sends.size(), "首条已下发");

      // 失败 ack：明细回退 WAIT 写 FAILED 事件，链头停在重试执行上，注册延迟重试
      h.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 2L,
          ack(planId, exec0, DispatchExecutionState.FAILED));
      h.drain();
      assertEquals(DispatchExecutionState.WAIT,
          h.admin.getDispatchPlanExecution(exec0).getDispatchExecutionState(), "失败后回退 WAIT");
      assertEquals(1, h.sends.size(), "失败不推进后继");
      assertEquals(2, h.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).size(),
          "初次下发与失败重试各注册一个看门狗");

      // 延迟到期重下发同一明细，成功后推进
      h.fireDelayed(h.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0));
      assertEquals(2, h.sends.size(), "到期重下发");
      assertEquals(exec0, h.sends.get(1).getDispatchPlanExecutionId(), "重发的是链头失败明细");
      h.invoke(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE, exec0, 3L,
          ack(planId, exec0, DispatchExecutionState.SUCCEED));
      h.drain();
      assertEquals(3, h.sends.size(), "成功后派发后继");
      assertEquals(exec1, h.sends.get(2).getDispatchPlanExecutionId());

      // 陈旧看门狗到期：明细已终态，跳过不重发
      h.fireDelayed(h.pendingDelayedIds(DelayedType.ADMIN_EXECUTION).get(0));
      assertEquals(3, h.sends.size(), "终态明细的过期看门狗不得重发");
    }
  }

  @Test
  void expandThenShrinkToTwoAndOneConverges() throws IOException {
    try (var h = harness("m1", "m2", "m3")) {
      seedClusterMeta(h, "m1");
      submit(h, 3);
      ackAll(h, h.admin.getDispatchPlan());
      assertEquals(3, h.admin.getClusterMeta().getReplicationFactor(), "扩容后目标副本数应更新为 3");

      // 3 → 2 缩容
      submit(h, 2);
      final var shrinkToTwo = h.admin.getDispatchPlan();
      assertEquals(1, shrinkToTwo.executionPlan().size(), "3→2 应生成 1 条 LEAVE");
      assertEquals(
          PartitionExecutionType.LEAVE, shrinkToTwo.executionPlan().get(0).getExecutionType());
      ackAll(h, shrinkToTwo);
      assertEquals(2, h.admin.getClusterMeta().getReplicationFactor(), "缩容后目标副本数应更新为 2");
      assertEquals(2, h.admin.getClusterMeta().getCurrentReplicationFactor());

      // 2 → 1 缩容
      submit(h, 1);
      final var shrinkToOne = h.admin.getDispatchPlan();
      assertEquals(1, shrinkToOne.executionPlan().size(), "2→1 应生成 1 条 LEAVE");
      ackAll(h, shrinkToOne);
      assertEquals(1, h.admin.getClusterMeta().getReplicationFactor(), "缩容后目标副本数应更新为 1");
      assertEquals(1, h.admin.getClusterMeta().getCurrentReplicationFactor());
    }
  }
}
