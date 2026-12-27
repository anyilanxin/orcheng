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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.processor;

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decode;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.encode;
import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GROUP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.ExecutionRecordFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionDistRegisterRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionShardStore;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** 初始化计划在 {@code BOOTSTRAP(P1)} 后按集群规模插入 {@code DIST_PARTITION_REGISTER} 单元测试。 */
class BusinessDispatchClusterExecutingInitRegisterTest {

  @Test
  void shouldInsertDistRegisterImmediatelyAfterBootstrapP1ForMultiPartitionInit() {
    final BusinessDispatchPlanRecord plan = buildInitPlan(100L, 5);
    runExecuting(plan);

    assertThat(plan.executionPlan().get(0).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
    assertThat(plan.executionPlan().get(1).getExecutionType())
        .isEqualTo(PartitionExecutionType.DIST_PARTITION_REGISTER);
    assertThat(plan.executionPlan().get(1).getExecutionOrder()).isEqualTo(1);
    assertThat(plan.executionPlan().get(1).executionMemberId()).isEqualTo("member-1");

    final PartitionDistRegisterRecord registerRecord =
        decode(
            plan.executionPlan().get(1).getPlanData(),
            PartitionExecutionType.DIST_PARTITION_REGISTER);
    assertThat(registerRecord.getPartitionId()).isEqualTo(1);
    assertThat(registerRecord.getRegisteredPartitionIds()).containsExactly(2, 3, 4, 5);
    assertThat(plan.executionPlan().get(2).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
    assertThat(plan.executionPlan().get(2).getExecutionOrder()).isEqualTo(2);
  }

  @Test
  void shouldNotInsertDistRegisterForSinglePartitionInit() {
    final BusinessDispatchPlanRecord plan = buildInitPlan(101L, 1);
    runExecuting(plan);

    assertThat(plan.executionPlan()).hasSize(1);
    assertThat(plan.executionPlan().get(0).getExecutionType())
        .isEqualTo(PartitionExecutionType.BOOTSTRAP);
  }

  private void runExecuting(final BusinessDispatchPlanRecord plan) {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final SqliteAdminStore store = mock(SqliteAdminStore.class);
    final BusinessStore businessStore = mock(BusinessStore.class);
    final PartitionShardStore shardStore = mock(PartitionShardStore.class);
    final AtomicLong seq = new AtomicLong(1000L);
    when(writer.getRepository()).thenReturn(store);
    when(store.businessRepository()).thenReturn(businessStore);
    when(store.partitionShardRepository()).thenReturn(shardStore);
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
}
