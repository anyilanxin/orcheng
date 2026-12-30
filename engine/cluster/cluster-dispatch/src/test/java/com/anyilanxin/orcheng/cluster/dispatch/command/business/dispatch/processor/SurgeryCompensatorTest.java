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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.processor;

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.encode;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.SideEffectProducer;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.ExecutionRecordFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionJoinRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionResumeRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchType;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * 数据手术补偿测试：已执行未配对的 FREEZE 补发 RESUME、已摘除未回归的 LEAVE 补发 re-JOIN；
 * 已恢复/已销毁/未执行的明细不补偿。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class SurgeryCompensatorTest {
  private static final String GROUP = "business-raft";
  private static final long PLAN_ID = 100L;

  private LogEventWriter writer;
  private ClusterDispatchClient dispatchClient;
  private ClusterTopologyService topologyService;
  private List<SideEffectProducer> sideEffects;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class);
    dispatchClient = mock(ClusterDispatchClient.class);
    topologyService = mock(ClusterTopologyService.class);
    sideEffects = new ArrayList<>();
    when(writer.getDispatchClient()).thenReturn(dispatchClient);
    when(writer.getClusterTopologyService()).thenReturn(topologyService);
    when(writer.nextKey()).thenReturn(9001L, 9002L, 9003L, 9004L, 9005L, 9006L);
    org.mockito.Mockito.doAnswer(
            inv -> {
              sideEffects.add(inv.getArgument(0));
              return null;
            })
        .when(writer)
        .addSideEffect(any(SideEffectProducer.class));
  }

  private void flushSideEffects() {
    sideEffects.forEach(SideEffectProducer::flush);
    sideEffects.clear();
  }

  @Test
  void shouldCompensateFrozenPartitionsAndRemovedFollowers() {
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    // p1：FREEZE 已执行（在途）且无 RESUME —— 补发 RESUME
    executions.add(execution(freeze(1, "member-1"), DispatchExecutionState.EXECUTED));
    // p2：FREEZE 成功且 RESUME 已成功 —— 不补偿
    executions.add(execution(freeze(2, "member-2"), DispatchExecutionState.SUCCEED));
    executions.add(execution(resume(2, "member-2"), DispatchExecutionState.SUCCEED));
    // p3：LEAVE 已执行且无 JOIN、分区未销毁 —— 补发 re-JOIN
    executions.add(execution(leave(3, "member-3"), DispatchExecutionState.EXECUTED));
    // p4：LEAVE 成功但分区已 STOP 销毁 —— 不补偿
    executions.add(execution(leave(4, "member-4"), DispatchExecutionState.SUCCEED));
    executions.add(execution(stop(4, "member-4"), DispatchExecutionState.SUCCEED));
    // p5：LEAVE 尚在 WAIT 未执行 —— 不补偿
    executions.add(execution(leave(5, "member-5"), DispatchExecutionState.WAIT));

    final BusinessDispatchPlanRecord plan = plan(executions, metaOf(3));
    SurgeryCompensator.compensate(writer, plan);
    // 副作用必须延迟到 Post-Commit 才真正触发网络发送
    verify(dispatchClient, times(0)).send(any(), any());
    flushSideEffects();

    final ArgumentCaptor<PartitionExecutionRecordValue> records =
        ArgumentCaptor.forClass(PartitionExecutionRecordValue.class);
    verify(dispatchClient, times(2)).send(records.capture(), any());
    final List<PartitionExecutionRecordValue> sent = records.getAllValues();
    assertEquals(2, sent.size());

    final PartitionResumeRecord resumeSent = (PartitionResumeRecord) sent.get(0);
    assertEquals(PartitionExecutionType.RESUME, resumeSent.getExecutionType());
    assertEquals(PartitionId.from(GROUP, 1), PartitionId.from(resumeSent.getPartitionGroup(), resumeSent.getPartitionId()));
    assertEquals("member-1", resumeSent.executionMemberId());

    final PartitionJoinRecord joinSent = (PartitionJoinRecord) sent.get(1);
    assertEquals(PartitionExecutionType.JOIN, joinSent.getExecutionType());
    assertEquals(3, joinSent.getPartitionMeta().getPartitionId());
    assertEquals("member-3", joinSent.executionMemberId());
  }

  @Test
  void shouldSkipWhenEverythingCompensated() {
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    executions.add(execution(freeze(1, "member-1"), DispatchExecutionState.SUCCEED));
    executions.add(execution(resume(1, "member-1"), DispatchExecutionState.SUCCEED));
    SurgeryCompensator.compensate(writer, plan(executions, List.of()));
    flushSideEffects();
    verify(dispatchClient, times(0)).send(any(), any());
  }

  @Test
  void shouldCompensateScaleDownLeaveFromOldMetaAndWaitFreeze() {
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    // 缩容场景：目标 meta 仅含保留分区 1，被摘除分区 9 仅存在于 oldMeta
    executions.add(execution(leave(9, "member-9"), DispatchExecutionState.EXECUTED));
    // 历史兼容：WAIT 态在途 FREEZE 也必须补发 RESUME
    executions.add(execution(freeze(1, "member-1"), DispatchExecutionState.WAIT));

    final BusinessDispatchPlanRecord plan = plan(executions, metaOf(1));
    plan.setOldMeta(metaOf(1, 9));
    SurgeryCompensator.compensate(writer, plan);
    flushSideEffects();

    final ArgumentCaptor<PartitionExecutionRecordValue> records =
        ArgumentCaptor.forClass(PartitionExecutionRecordValue.class);
    verify(dispatchClient, times(2)).send(records.capture(), any());
    // RESUME 先于 re-JOIN 发出
    assertEquals(PartitionExecutionType.RESUME, records.getAllValues().get(0).getExecutionType());
    assertEquals(PartitionExecutionType.JOIN, records.getAllValues().get(1).getExecutionType());
  }

  @Test
  void shouldCompensateSecondDonationFailureOnSameDonorInExecutionOrder() {
    // R2-P0-04(1)：同一捐赠分区 P1 完成首轮捐赠后，在第二轮捐赠失败——必须按 execution_order 重放并同时补发 RESUME 与 re-JOIN
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    // 故意打乱列表顺序以验证按 execution_order 排序重放
    executions.add(execution(join(1, "follower-2"), DispatchExecutionState.WAIT, 7));
    executions.add(execution(resume(1, "leader-1"), DispatchExecutionState.WAIT, 6));
    executions.add(execution(freeze(1, "leader-1"), DispatchExecutionState.EXECUTED, 5));
    executions.add(execution(leave(1, "follower-2"), DispatchExecutionState.SUCCEED, 4));
    executions.add(execution(join(1, "follower-2"), DispatchExecutionState.SUCCEED, 3));
    executions.add(execution(resume(1, "leader-1"), DispatchExecutionState.SUCCEED, 2));
    executions.add(execution(freeze(1, "leader-1"), DispatchExecutionState.SUCCEED, 1));
    executions.add(execution(leave(1, "follower-2"), DispatchExecutionState.SUCCEED, 0));

    final BusinessDispatchPlanRecord plan = plan(executions, metaOf(1));
    SurgeryCompensator.compensate(writer, plan);
    flushSideEffects();

    final ArgumentCaptor<PartitionExecutionRecordValue> records =
        ArgumentCaptor.forClass(PartitionExecutionRecordValue.class);
    verify(dispatchClient, times(2)).send(records.capture(), any());
    final PartitionResumeRecord resumeSent = (PartitionResumeRecord) records.getAllValues().get(0);
    assertEquals(PartitionExecutionType.RESUME, resumeSent.getExecutionType());
    assertEquals(1, resumeSent.getPartitionId());
    final PartitionJoinRecord joinSent = (PartitionJoinRecord) records.getAllValues().get(1);
    assertEquals(PartitionExecutionType.JOIN, joinSent.getExecutionType());
    assertEquals(1, joinSent.getPartitionMeta().getPartitionId());
    assertEquals("follower-2", joinSent.executionMemberId());
  }

  @Test
  void shouldNotEmitReJoinOnClusterBalancePlanCancel() {
    // R2-P0-04(2)：CLUSTER_BALANCE 计划的 LEAVE 属于副本迁移而非数据手术，取消时绝不得补发 re-JOIN 导致 RF+1 膨胀
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    executions.add(execution(leave(3, "member-3"), DispatchExecutionState.SUCCEED, 0));

    final BusinessDispatchPlanRecord plan = plan(executions, metaOf(3));
    plan.setDispatchPlanType(BusinessDispatchType.CLUSTER_BALANCE);
    SurgeryCompensator.compensate(writer, plan);
    flushSideEffects();

    verify(dispatchClient, times(0)).send(any(), any());
  }

  @Test
  void shouldResolveLiveLeaderForResumeAndFallbackOnlyWhenNull() {
    // R2-P0-04(3)：补发 RESUME 优先路由到实时 Leader；仅当实时 Leader 为 null 时回落历史 executionMemberId
    when(topologyService.getPartitionLeader(PartitionId.from(GROUP, 1)))
        .thenReturn(MemberId.from("live-leader-9"));
    when(topologyService.getPartitionLeader(PartitionId.from(GROUP, 2))).thenReturn(null);

    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    executions.add(execution(freeze(1, "stale-leader-1"), DispatchExecutionState.EXECUTED, 0));
    executions.add(execution(freeze(2, "fallback-leader-2"), DispatchExecutionState.EXECUTED, 1));

    SurgeryCompensator.compensate(writer, plan(executions, metaOf(1, 2)));
    flushSideEffects();

    final ArgumentCaptor<PartitionExecutionRecordValue> records =
        ArgumentCaptor.forClass(PartitionExecutionRecordValue.class);
    verify(dispatchClient, times(2)).send(records.capture(), any());
    assertEquals("live-leader-9", records.getAllValues().get(0).executionMemberId());
    assertEquals("fallback-leader-2", records.getAllValues().get(1).executionMemberId());
  }

  private BusinessDispatchPlanRecord plan(
      final List<BusinessDispatchPlanExecutionRecord> executions,
      final List<PartitionInfoMetaRecord> meta) {
    final BusinessDispatchPlanRecord plan = new BusinessDispatchPlanRecord();
    plan.setDispatchPlanId(PLAN_ID);
    plan.setDispatchPlanType(BusinessDispatchType.CHANGE_PARTITION);
    plan.setMeta(meta);
    plan.setExecutionPlan(executions);
    return plan;
  }

  private List<PartitionInfoMetaRecord> metaOf(final int... partitionIds) {
    final List<PartitionInfoMetaRecord> meta = new ArrayList<>();
    for (final int partitionId : partitionIds) {
      meta.add(new PartitionInfoMetaRecord().setPartitionGroup(GROUP).setPartitionId(partitionId));
    }
    return meta;
  }

  private BusinessDispatchPlanExecutionRecord execution(
      final UnifiedRecordValue payload, final DispatchExecutionState state) {
    return execution(payload, state, 0);
  }

  private BusinessDispatchPlanExecutionRecord execution(
      final UnifiedRecordValue payload, final DispatchExecutionState state, final int order) {
    final PartitionExecutionRecordValue executionPayload = (PartitionExecutionRecordValue) payload;
    final BusinessDispatchPlanExecutionRecord execution = new BusinessDispatchPlanExecutionRecord();
    execution
        .setDispatchPlanId(PLAN_ID)
        .setDispatchPlanExecutionId(executionPayload.getDispatchPlanExecutionId())
        .setExecutionOrder(order)
        .setExecutionType(executionPayload.getExecutionType())
        .setExecutionMemberId(executionPayload.executionMemberId())
        .setDispatchExecutionState(state)
        .setPlanData(encode(payload));
    return execution;
  }

  private UnifiedRecordValue join(final int partitionId, final String memberId) {
    return ExecutionRecordFactory.join(
        PLAN_ID,
        partitionId * 10L + 4,
        memberId,
        new PartitionInfoMetaRecord().setPartitionGroup(GROUP).setPartitionId(partitionId));
  }

  private UnifiedRecordValue freeze(final int partitionId, final String memberId) {
    return ExecutionRecordFactory.freeze(
        PLAN_ID, partitionId * 10L, memberId, PartitionId.from(GROUP, partitionId), false);
  }

  private UnifiedRecordValue resume(final int partitionId, final String memberId) {
    return ExecutionRecordFactory.resume(
        PLAN_ID, partitionId * 10L + 1, memberId, PartitionId.from(GROUP, partitionId));
  }

  private UnifiedRecordValue leave(final int partitionId, final String memberId) {
    return ExecutionRecordFactory.leave(
        PLAN_ID, partitionId * 10L + 2, memberId, PartitionId.from(GROUP, partitionId));
  }

  private UnifiedRecordValue stop(final int partitionId, final String memberId) {
    return ExecutionRecordFactory.stop(
        PLAN_ID, partitionId * 10L + 3, memberId, PartitionId.from(GROUP, partitionId));
  }
}
