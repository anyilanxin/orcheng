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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.configuration.broker.AuthorizationCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.processor.DistributeParallelCreateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.serial.processor.DistributeSerialCreateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.incident.processor.IncidentResolveProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.job.processor.JobTimeOutProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.variable.processor.VariableUpdateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.processdefinition.processor.ActivateProcessDefinitionApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.usertask.processor.UserTaskCreateProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.TypedRecordReader;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.serial.DistributeSerialRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.incodent.IncidentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processdefinition.activate.ProcessDefinitionActivateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.usertask.create.UserTaskCreateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.serial.DistributeSerialLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.incident.IncidentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.incident.IncidentType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;
import com.anyilanxin.orcheng.protocol.business.record.command.variable.VariableLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.incident.CommandApiIncidentValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryAppliers;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.job.MutableJobRepository;
import com.anyilanxin.orcheng.store.business.modules.job.applier.impl.RocksdbRepositoryJobTimedOutApplierImpl;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.agrona.collections.IntHashSet;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;

/**
 * `bpmn-execution` 与联动 `business-store` 加固回归测试。
 */
@SuppressWarnings("unchecked")
class ExecutionHardeningRegressionTest {

  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> logRecord(
      final long key, final long requestId, final T value) {
    final BusinessLogRecord<T> record = mock(BusinessLogRecord.class);
    when(record.getKey()).thenReturn(key);
    when(record.getRequestId()).thenReturn(requestId);
    when(record.getValue()).thenReturn(value);
    return record;
  }

  @Test
  void batchProcessingCollectDoesNotReAppendInitialCommandAsSkipped() {
    final CommandApiHandle apiHandle = mock(CommandApiHandle.class);
    final BusinessRepositoryAppliers appliers = mock(BusinessRepositoryAppliers.class);
    final BatchProcessingCollect collect = new BatchProcessingCollect(apiHandle, appliers, 1);

    final TypedRecordReader initial = mock(TypedRecordReader.class);
    collect.addInitCommand(initial);
    assertTrue(collect.hasNext());
    collect.next();
    assertTrue(collect.waitWrite().isEmpty());
  }

  @Test
  void batchProcessingCollectOmitsConsumedInternalCommandsAndReusesMetadataPool() {
    final CommandApiHandle apiHandle = mock(CommandApiHandle.class);
    final BusinessRepositoryAppliers appliers = mock(BusinessRepositoryAppliers.class);
    final BatchProcessingCollect collect = new BatchProcessingCollect(apiHandle, appliers, 1);

    final var m1 = collect.borrowMetadata();
    m1.valueLifeCycle(
        com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle.TRIGGER);
    collect.addCommand(
        100L,
        new com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord()
            .setTimerId(100L)
            .setDueDate(1000L)
            .setProcessDefinitionKey("test"),
        m1);
    final var m2 = collect.borrowMetadata();
    m2.valueLifeCycle(
        com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle.TRIGGER);
    collect.addCommand(
        200L,
        new com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord()
            .setTimerId(200L)
            .setDueDate(2000L)
            .setProcessDefinitionKey("test"),
        m2);

    // 消费第一条：不应作为 skipped 写入 Raft 日志
    final var consumed = collect.next();
    assertEquals(100L, consumed.getKey());
    // 剩余未消费的 200L（模拟 maxBatch 溢出）：必须保留在 waitWrite() 中以正常命令续跑
    assertEquals(1, collect.waitWrite().size());
    assertEquals(200L, collect.waitWrite().getFirst().key());
    assertTrue(!collect.waitWrite().getFirst().isSkipProcessing());

    // reset 后 metadata 池复用到同一实例
    collect.reset();
    assertTrue(collect.borrowMetadata() == m1);
  }

  @Test
  void distributeSerialCreateRemovesPartitionByValueNotIndex() {
    final LogEventWriter writer = mock(LogEventWriter.class);
    when(writer.nextShardKey()).thenReturn(99L);
    when(writer.millis()).thenReturn(1000L);
    when(writer.getPartitionId()).thenReturn(1);
    final IntHashSet active = new IntHashSet();
    active.add(1);
    when(writer.getActivityPartitionIds()).thenReturn(active);

    final DistributeSerialRecord value = new DistributeSerialRecord();
    new DistributeSerialCreateProcessor(writer).processRecord(logRecord(1L, 10L, value));

    verify(writer)
        .addCommand(eq(99L), eq(DistributeSerialLifeCycle.DISTRIBUTE_COMPLETE), eq(10L), any());
  }

  @Test
  void distributeParallelCreateSinglePartitionUsesParallelEnum() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository().distributeParallelRepository().getLatestDistSeq()).thenReturn(0L);
    when(writer.getRepository().distributeParallelRepository().getManagedPartitionIds())
        .thenReturn(List.of());
    when(writer.nextShardKey()).thenReturn(88L);
    when(writer.millis()).thenReturn(1000L);
    when(writer.getPartitionId()).thenReturn(1);
    final IntHashSet active = new IntHashSet();
    active.add(1);
    when(writer.getActivityPartitionIds()).thenReturn(active);

    final DistributeParallelRecord value = new DistributeParallelRecord().setHaveFollowUp(false);
    new DistributeParallelCreateProcessor(writer).processRecord(logRecord(1L, 10L, value));

    verify(writer)
        .addCommand(eq(88L), eq(DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE), eq(10L), any());
  }

  @Test
  void jobTimeOutProcessorSkipsCompletedJob() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository().jobRepository().query(7L)).thenReturn(Optional.empty());
    final JobRecord stalePayload = new JobRecord().setJobId(7L).setDueDate(5000L);

    new JobTimeOutProcessor(writer).processRecord(logRecord(7L, 1L, stalePayload));

    verify(writer, never()).addEvent(anyLong(), eq(JobLifeCycle.TIMED_OUT), anyLong(), any());
  }

  @Test
  void jobTimedOutApplierDoesNotMutateLoggedRecordValue() {
    final BusinessRepository businessRepo = mock(BusinessRepository.class);
    final MutableJobRepository jobRepo = mock(MutableJobRepository.class);
    when(businessRepo.jobRepository()).thenReturn(jobRepo);
    final JobRecord stored =
        new JobRecord()
            .setJobId(7L)
            .setJobType("task")
            .setJobKind(JobKindType.ACTIVITY)
            .setProcessDefinitionKey("p1")
            .setProcessDefinitionId(1L)
            .setProcessInstanceId(2L)
            .setLifeCycle(JobLifeCycle.CREATED)
            .setState(JobState.ACTIVE)
            .setDueDate(5000L)
            .setRetries(2);
    when(jobRepo.query(7L)).thenReturn(Optional.of(stored));

    final JobRecord logged =
        new JobRecord()
            .setJobId(7L)
            .setJobType("task")
            .setJobKind(JobKindType.ACTIVITY)
            .setProcessDefinitionKey("p1")
            .setProcessDefinitionId(1L)
            .setProcessInstanceId(2L)
            .setLifeCycle(JobLifeCycle.CREATED)
            .setState(JobState.ACTIVE)
            .setDueDate(5000L)
            .setRetries(2);
    new RocksdbRepositoryJobTimedOutApplierImpl(businessRepo).applyState(7L, logged);

    assertEquals(5000L, logged.getDueDate());
    verify(jobRepo).unActivated(eq(7L), any(JobRecord.class));
    verify(jobRepo).update(eq(7L), any(JobRecord.class));
  }

  @Test
  void variableUpdateProcessorPersistsMergedVariablesAndFallsBackToProcessScope() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository()).thenReturn(repo);

    final VariableRecord existing =
        new VariableRecord().setScopId(55L).setVariables(Map.of("a", 1));
    when(repo.variableRepository().getRecord(55L)).thenReturn(Optional.of(existing));

    final VariableRecord delta = new VariableRecord().setScopId(55L).setVariables(Map.of("b", 2));
    new VariableUpdateProcessor(writer).processRecord(logRecord(55L, 11L, delta));

    final ArgumentCaptor<VariableRecord> captor = ArgumentCaptor.forClass(VariableRecord.class);
    verify(writer).addEvent(eq(55L), eq(VariableLifeCycle.UPDATED), eq(11L), captor.capture());
    final Map<String, Object> merged = captor.getValue().getVariables();
    assertEquals(2, merged.size());
    assertEquals(1L, ((Number) merged.get("a")).longValue());
    assertEquals(2L, ((Number) merged.get("b")).longValue());

    when(repo.variableRepository().getRecord(77L)).thenReturn(Optional.empty());
    when(repo.instanceRepository().getRecord(77L)).thenReturn(null);
    when(repo.processInstanceRepository().getRecord(77L))
        .thenReturn(
            new ProcessInstanceRecord()
                .setProcessInstanceId(77L)
                .setProcessDefinitionId(3L)
                .setTenantId("t1"));
    final VariableRecord procDelta =
        new VariableRecord().setScopId(77L).setVariables(Map.of("p", 9));
    new VariableUpdateProcessor(writer).processRecord(logRecord(77L, 12L, procDelta));
    verify(writer).addEvent(eq(77L), eq(VariableLifeCycle.CREATED), eq(12L), any());
  }

  @Test
  void incidentResolveEmitsResponseAndConcreteKey() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository()).thenReturn(repo);
    when(writer.millis()).thenReturn(2000L);
    final ActivityInstanceRecord ai = new ActivityInstanceRecord().setActivityInstanceId(404L);
    when(repo.instanceRepository().getRecord(404L)).thenReturn(ai);

    final IncidentRecord incident =
        new IncidentRecord()
            .setIncidentId(99L)
            .setIncidentType(IncidentType.ACTIVITY)
            .setActivityInstanceId(404L)
            .setIncidentRecordValueType(ValueType.ACTIVITY)
            .setIncidentRecordLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    new IncidentResolveProcessor(writer).processRecord(logRecord(99L, 21L, incident));

    verify(writer).addEvent(eq(99L), eq(IncidentLifeCycle.RESOLVED), eq(21L), any());
    verify(writer)
        .addCommand(eq(404L), eq(ActivityInstanceLifeCycle.ACTIVATED), eq(21L), eq(ai));
    verify(writer)
        .adResponse(eq(CommandApiIncidentValueLifeCycle.RESOLVE_RESPONSE), eq(21L), any());
  }

  @Test
  void batchBehaviorHandleTerminatedLongEmitsCommandNotEvent() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ProcessInstanceBatchRecord batchRecord =
        new ProcessInstanceBatchRecord().setBatchId(500L).setRequestId(30L);
    when(writer.getRepository().batchRepository().query(500L))
        .thenReturn(Optional.of(batchRecord));

    new BatchBehavior(writer).handleTerminatedBatchReference(500L);

    verify(writer)
        .addCommand(eq(500L), eq(ProcessInstanceBatchState.BATCH_COMPLETE), eq(30L), eq(batchRecord));
  }

  @Test
  void authorizationHandlerAllowsCandidateGroupWhenCandidateUsersAlsoSet() {
    final LogEventWriter writer = mock(LogEventWriter.class);
    final BrokerCfg brokerCfg = new BrokerCfg();
    final AuthorizationCfg cfg = brokerCfg.getAuthorization();
    cfg.setEnabled(true);
    final ObjectProvider<BrokerCfg> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(brokerCfg);
    final BeanFactory beanFactory = mock(BeanFactory.class);
    when(beanFactory.getBeanProvider(BrokerCfg.class)).thenReturn(provider);
    when(writer.getBeanFactory()).thenReturn(beanFactory);
    when(writer.currentAuthorizationMetadata())
        .thenReturn("{\"userId\":\"bob\",\"groups\":[\"ops\"],\"actFor\":[]}");

    final UserTaskRecord task =
        new UserTaskRecord()
            .setCandidateUsers(List.of("alice"))
            .setCandidateGroups(List.of("ops"));
    final AuthorizationHandler handler = new AuthorizationHandler(writer);
    assertDoesNotThrow(() -> handler.checkCompleteTask(task));
  }

  @Test
  void stubApiProcessorsReturnExplicitErrorInsteadOfHanging() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    new ActivateProcessDefinitionApiProcessor(writer)
        .processRecord(logRecord(1L, 101L, new ProcessDefinitionActivateRequestRecord()));
    verify(writer).adErrorResponse(eq(101L), eq(-1), eq("业务暂未实现"));

    new UserTaskCreateProcessor(writer)
        .processRecord(logRecord(2L, 102L, new UserTaskCreateRequestRecord()));
    verify(writer).adErrorResponse(eq(102L), eq(-1), eq("业务暂未实现"));
  }
}
