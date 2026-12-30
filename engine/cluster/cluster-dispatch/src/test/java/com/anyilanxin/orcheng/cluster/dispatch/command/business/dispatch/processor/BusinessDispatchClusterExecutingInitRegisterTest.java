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

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decode;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.encode;
import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GROUP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.ExecutionRecordFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionRegisterRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionScaleUpRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionShardStore;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** 初始化计划与扩容计划编排单元测试（{@code PARTITION_REGISTER} / {@code BOOTSTRAP} / {@code JOIN} / {@code PARTITION_SCALE_UP}）。 */
class BusinessDispatchClusterExecutingInitRegisterTest {

  @Test
  void shouldInsertPartitionRegisterImmediatelyAfterBootstrapP1ForMultiPartitionInit() {
    final BusinessDispatchPlanRecord plan = buildInitPlan(100L, 5);
    runExecuting(plan);

    assertThat(plan.executionPlan().get(0).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
    assertThat(plan.executionPlan().get(1).getExecutionType())
        .isEqualTo(PartitionExecutionType.PARTITION_REGISTER);
    assertThat(plan.executionPlan().get(1).getExecutionOrder()).isEqualTo(1);
    assertThat(plan.executionPlan().get(1).executionMemberId()).isEqualTo("member-1");

    final PartitionRegisterRecord registerRecord =
        decode(
            plan.executionPlan().get(1).getPlanData(),
            PartitionExecutionType.PARTITION_REGISTER);
    assertThat(registerRecord.getPartitionId()).isEqualTo(1);
    assertThat(registerRecord.getRegisteredPartitionIds()).containsExactly(2, 3, 4, 5);
    assertThat(registerRecord.isScaleUpPreRegister()).isFalse();
    assertThat(plan.executionPlan().get(2).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
    assertThat(plan.executionPlan().get(2).getExecutionOrder()).isEqualTo(2);
  }

  @Test
  void shouldNotInsertPartitionRegisterForSinglePartitionInit() {
    final BusinessDispatchPlanRecord plan = buildInitPlan(101L, 1);
    runExecuting(plan);

    assertThat(plan.executionPlan()).hasSize(1);
    assertThat(plan.executionPlan().get(0).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
  }

  @Test
  void shouldOrderSingleReplicaScaleUpAsRegisterThenBootstrapThenScaleUp() {
    final BusinessDispatchPlanRecord plan = buildScaleUpPlan(102L, List.of(2, 3, 4), 1);
    runExecuting(plan);

    // 期望序列：PARTITION_REGISTER(P1, [2,3,4], preRegister=true) -> (BOOTSTRAP -> PARTITION_SCALE_UP) x3
    assertThat(plan.executionPlan()).hasSize(7);
    assertThat(plan.executionPlan().get(0).getExecutionType())
        .isEqualTo(PartitionExecutionType.PARTITION_REGISTER);
    assertThat(plan.executionPlan().get(0).executionMemberId()).isEqualTo("member-1");
    final PartitionRegisterRecord pinRecord =
        decode(
            plan.executionPlan().get(0).getPlanData(),
            PartitionExecutionType.PARTITION_REGISTER);
    assertThat(pinRecord.getPartitionId()).isEqualTo(1);
    assertThat(pinRecord.getRegisteredPartitionIds()).containsExactly(2, 3, 4);
    assertThat(pinRecord.isScaleUpPreRegister()).isTrue();

    assertThat(plan.executionPlan())
        .extracting(BusinessDispatchPlanExecutionRecord::getExecutionType)
        .containsExactly(
            PartitionExecutionType.PARTITION_REGISTER,
            PartitionExecutionType.BOOTSTRAP,
            PartitionExecutionType.PARTITION_SCALE_UP,
            PartitionExecutionType.BOOTSTRAP,
            PartitionExecutionType.PARTITION_SCALE_UP,
            PartitionExecutionType.BOOTSTRAP,
            PartitionExecutionType.PARTITION_SCALE_UP);
    // 全部 PARTITION_SCALE_UP 统一发往业务分区 1 Leader (member-1) 并携带新分区 id
    for (int i = 0; i < 3; i++) {
      final var exec = plan.executionPlan().get(2 + i * 2);
      assertThat(exec.executionMemberId()).isEqualTo("member-1");
      final PartitionScaleUpRecord scaleUp =
          decode(exec.getPlanData(), PartitionExecutionType.PARTITION_SCALE_UP);
      assertThat(scaleUp.getPartitionId()).isEqualTo(1);
      assertThat(scaleUp.getScaledUpPartitionId()).isEqualTo(2 + i);
    }
  }

  @Test
  void shouldOrderMultiReplicaScaleUpWithJoinBeforePartitionScaleUp() {
    final BusinessDispatchPlanRecord plan = buildScaleUpPlan(103L, List.of(2, 3), 3);
    runExecuting(plan);

    // 期望序列：REGISTER(P1,[2,3],preRegister=true) -> BOOTSTRAP(2) -> JOIN(2) -> JOIN(2) -> SCALE_UP(P1,2)
    //                                             -> BOOTSTRAP(3) -> JOIN(3) -> JOIN(3) -> SCALE_UP(P1,3)
    assertThat(plan.executionPlan())
        .extracting(BusinessDispatchPlanExecutionRecord::getExecutionType)
        .containsExactly(
            PartitionExecutionType.PARTITION_REGISTER,
            PartitionExecutionType.BOOTSTRAP,
            PartitionExecutionType.JOIN,
            PartitionExecutionType.JOIN,
            PartitionExecutionType.PARTITION_SCALE_UP,
            PartitionExecutionType.BOOTSTRAP,
            PartitionExecutionType.JOIN,
            PartitionExecutionType.JOIN,
            PartitionExecutionType.PARTITION_SCALE_UP);
    final PartitionScaleUpRecord scaleUp2 =
        decode(
            plan.executionPlan().get(4).getPlanData(), PartitionExecutionType.PARTITION_SCALE_UP);
    assertThat(scaleUp2.getPartitionId()).isEqualTo(1);
    assertThat(scaleUp2.getScaledUpPartitionId()).isEqualTo(2);
    assertThat(plan.executionPlan().get(4).executionMemberId()).isEqualTo("member-1");
    final PartitionScaleUpRecord scaleUp3 =
        decode(
            plan.executionPlan().get(8).getPlanData(), PartitionExecutionType.PARTITION_SCALE_UP);
    assertThat(scaleUp3.getPartitionId()).isEqualTo(1);
    assertThat(scaleUp3.getScaledUpPartitionId()).isEqualTo(3);
    assertThat(plan.executionPlan().get(8).executionMemberId()).isEqualTo("member-1");
    final var orders =
        plan.executionPlan().stream()
            .map(BusinessDispatchPlanExecutionRecord::getExecutionOrder)
            .toList();
    assertThat(orders).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8);
  }

  @Test
  void shouldDeferPartitionShardAppliedForScaleUpNewShardsUntilBootstrapAck() {
    final BusinessDispatchPlanRecord scaleUpPlan = buildScaleUpPlan(104L, List.of(2, 3), 1);
    final LogEventWriter scaleUpWriter = runExecutingAndReturnWriter(scaleUpPlan);

    // 扩容新分配分片仅更新全局 shard 元数据序号，绝不在启动期提前落库 APPLIED（防取消后残留孤儿行）
    verify(scaleUpWriter, times(2))
        .addEvent(
            eq(PartitionShardMetaLifeCycle.UPDATED),
            anyLong(),
            any(PartitionShardMetaRecord.class));
    verify(scaleUpWriter, never())
        .addEvent(
            eq(PartitionShardLifeCycle.APPLIED), anyLong(), any(PartitionShardRecord.class));

    // 全新初始化集群（bootstrapSnapshot=false）仍按原语义立即发射 APPLIED
    final BusinessDispatchPlanRecord initPlan = buildInitPlan(105L, 2);
    final LogEventWriter initWriter = runExecutingAndReturnWriter(initPlan);
    verify(initWriter, times(2))
        .addEvent(
            eq(PartitionShardLifeCycle.APPLIED), anyLong(), any(PartitionShardRecord.class));
  }

  private void runExecuting(final BusinessDispatchPlanRecord plan) {
    runExecutingAndReturnWriter(plan);
  }

  private LogEventWriter runExecutingAndReturnWriter(final BusinessDispatchPlanRecord plan) {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final SqliteAdminStore store = mock(SqliteAdminStore.class);
    final BusinessStore businessStore = mock(BusinessStore.class);
    final PartitionShardStore shardStore = mock(PartitionShardStore.class);
    final ClusterTopologyService topologyService = mock(ClusterTopologyService.class);
    final AtomicLong seq = new AtomicLong(1000L);
    when(writer.getRepository()).thenReturn(store);
    when(writer.getClusterTopologyService()).thenReturn(topologyService);
    when(topologyService.getPartitionLeader(PartitionId.from(BUSINESS_RAFT_GROUP, 1)))
        .thenReturn(MemberId.from("member-1"));
    when(store.businessRepository()).thenReturn(businessStore);
    when(store.partitionShardRepository()).thenReturn(shardStore);
    when(shardStore.getPartitionProxiedShards()).thenReturn(List.of());
    final var keyStore =
        mock(com.anyilanxin.orcheng.store.admin.modules.key.KeyStore.class);
    when(keyStore.getAsLong()).thenAnswer(_ -> seq.incrementAndGet());
    when(store.keyRepository()).thenReturn(keyStore);
    when(businessStore.getDispatchPlan(plan.getDispatchPlanId())).thenReturn(plan);
    when(shardStore.getPartitionShardMeta())
        .thenReturn(new PartitionShardMetaRecord().setMaxPartitionShardId(0));

    final AdminLogRecord<BusinessDispatchPlanRecord> logRecord =
        mock(AdminLogRecord.class);
    when(logRecord.getValue()).thenReturn(plan);
    when(logRecord.getRequestId()).thenReturn(1L);

    new BusinessDispatchClusterExecutingProcessor(writer).processRecord(logRecord);
    return writer;
  }

  private BusinessDispatchPlanRecord buildInitPlan(final long planId, final int partitionCount) {
    final List<PartitionInfoMetaRecord> meta = new ArrayList<>();
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    for (int p = 1; p <= partitionCount; p++) {
      final String memberId = "member-" + p;
      final PartitionInfoMetaRecord pMeta =
          new PartitionInfoMetaRecord()
              .setPartitionGroup(BUSINESS_RAFT_GROUP)
              .setPartitionId(p)
              .setTargetPriority(1)
              .setPrimaryMemberId(memberId);
      pMeta.members().add().setMemberId(memberId).setPriority(1);
      meta.add(pMeta);
      final var bootstrap =
          ExecutionRecordFactory.bootstrap(planId, p, memberId, pMeta, false);
      executions.add(
          new BusinessDispatchPlanExecutionRecord()
              .setDispatchPlanId(planId)
              .setDispatchPlanExecutionId(p)
              .setExecutionOrder(p - 1)
              .setPartitionType(PartitionType.BUSINESS)
              .setExecutionType(PartitionExecutionType.BOOTSTRAP)
              .setDispatchMemberId(memberId)
              .setExecutionMemberId(memberId)
              .setPlanData(encode(bootstrap)));
    }
    return new BusinessDispatchPlanRecord()
        .setDispatchPlanId(planId)
        .setMeta(meta)
        .setExecutionPlan(executions);
  }

  private BusinessDispatchPlanRecord buildScaleUpPlan(
      final long planId, final List<Integer> addedPartitions, final int replicationFactor) {
    final List<PartitionInfoMetaRecord> meta = new ArrayList<>();
    final List<BusinessDispatchPlanExecutionRecord> executions = new ArrayList<>();
    final PartitionInfoMetaRecord p1Meta =
        new PartitionInfoMetaRecord()
            .setPartitionGroup(BUSINESS_RAFT_GROUP)
            .setPartitionId(1)
            .setTargetPriority(1)
            .setPrimaryMemberId("member-1");
    p1Meta.members().add().setMemberId("member-1").setPriority(1);
    meta.add(p1Meta);
    int order = 0;
    long execId = 10;
    for (final int p : addedPartitions) {
      final String memberId = "member-" + p;
      final PartitionInfoMetaRecord pMeta =
          new PartitionInfoMetaRecord()
              .setPartitionGroup(BUSINESS_RAFT_GROUP)
              .setPartitionId(p)
              .setTargetPriority(replicationFactor)
              .setPrimaryMemberId(memberId);
      for (int r = 0; r < replicationFactor; r++) {
        pMeta.members().add().setMemberId(r == 0 ? memberId : "follower-" + r).setPriority(1);
      }
      meta.add(pMeta);
      final var bootstrap = ExecutionRecordFactory.bootstrap(planId, execId, memberId, pMeta, true);
      executions.add(
          new BusinessDispatchPlanExecutionRecord()
              .setDispatchPlanId(planId)
              .setDispatchPlanExecutionId(execId++)
              .setExecutionOrder(order++)
              .setPartitionType(PartitionType.BUSINESS)
              .setExecutionType(PartitionExecutionType.BOOTSTRAP)
              .setDispatchMemberId(memberId)
              .setExecutionMemberId(memberId)
              .setPlanData(encode(bootstrap)));
      for (int r = 1; r < replicationFactor; r++) {
        final String followerId = "follower-" + r;
        final var join = ExecutionRecordFactory.join(planId, execId, followerId, pMeta);
        executions.add(
            new BusinessDispatchPlanExecutionRecord()
                .setDispatchPlanId(planId)
                .setDispatchPlanExecutionId(execId++)
                .setExecutionOrder(order++)
                .setPartitionType(PartitionType.BUSINESS)
                .setExecutionType(PartitionExecutionType.JOIN)
                .setDispatchMemberId(followerId)
                .setExecutionMemberId(followerId)
                .setPlanData(encode(join)));
      }
    }
    return new BusinessDispatchPlanRecord()
        .setDispatchPlanId(planId)
        .setMeta(meta)
        .setExecutionPlan(executions);
  }
}
