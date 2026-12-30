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
package com.anyilanxin.orcheng.engine.bpmn.command;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.processor.BatchCompletedProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.processor.BatchTerminateExecutorProcessProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.processor.BatchTerminateExecutorProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.eventsubprocess.EventSubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess.SubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor.BpmnProcessElementActivatedProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor.BpmnProcessElementCompletingProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.BpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCreatedApplierImpl;
import com.anyilanxin.orcheng.utils.Either;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

/** 真实 RocksDB 测试：流程级 & 嵌入子流程级中断/非中断 Message & Signal EventSubProcess 全生命周期。 */
class EventSubProcessRocksdbTest {
  private static final long DEF_ID = 10L;
  private static final long REQ_ID = 500L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private LogEventWriter writer;
  private VariableBehavior variableBehavior;
  private CatchEventBehavior catchEventBehavior;
  private ActivityInstanceBehavior activityInstanceBehavior;
  private BatchBehavior batchBehavior;
  private InputOutputBehavior inputOutputBehavior;
  private TimerDueDateChecker timerChecker;
  private BpmnProcess processModel;
  private AtomicLong idSeq;
  private List<ActivityInstanceRecord> activatingActivities;
  private List<Long> completingIds;
  private List<Long> terminatingIds;
  private List<Long> activatingAfterIds;
  private List<ProcessInstanceBatchRecord> emittedBatches;
  private List<Long> correlatedMsgSubIds;
  private List<Long> correlatedSigSubIds;
  private long piId;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("esp-live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, partitionShards, null, new SimpleMeterRegistry())
            .create();

    idSeq = new AtomicLong(600L);
    piId = Protocol.encodeShardId(2, 100L);
    activatingActivities = new ArrayList<>();
    completingIds = new ArrayList<>();
    terminatingIds = new ArrayList<>();
    activatingAfterIds = new ArrayList<>();
    emittedBatches = new ArrayList<>();
    correlatedMsgSubIds = new ArrayList<>();
    correlatedSigSubIds = new ArrayList<>();

    processModel = new BpmnProcess("proc-esp");
    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    when(runtime.executableProcess()).thenReturn(processModel);
    final BpmnResourceRepository bpmnRepo = mock(BpmnResourceRepository.class);
    when(bpmnRepo.getRuntime(DEF_ID)).thenReturn(runtime);

    final BusinessRepository repoSpy = spy(realRepo);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    variableBehavior = mock(VariableBehavior.class);
    when(variableBehavior.scriptContext(any(ActivityContent.class))).thenReturn(Map::of);
    inputOutputBehavior = mock(InputOutputBehavior.class);
    when(inputOutputBehavior.createActivityInput(any(), any())).thenReturn(Either.right(true));
    when(inputOutputBehavior.createActivityOutput(any(), any())).thenReturn(Either.right(true));
    timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);

    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.millis()).thenReturn(20000L);
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));

    catchEventBehavior =
        new CatchEventBehavior(writer, variableBehavior, timerChecker, mock(JobBehavior.class));
    activityInstanceBehavior =
        new ActivityInstanceBehavior(mock(JobBehavior.class), writer, mock(IncidentBehavior.class));
    batchBehavior = new BatchBehavior(writer);

    when(behavior.catchEvent()).thenReturn(catchEventBehavior);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(inputOutputBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(activityInstanceBehavior);
    when(behavior.batchBehavior()).thenReturn(batchBehavior);
    when(behavior.compensationBehavior())
        .thenReturn(
            mock(
                com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation
                    .CompensationBehavior.class));
    when(behavior.incidentBehavior()).thenReturn(mock(IncidentBehavior.class));
    when(behavior.jobBehavior()).thenReturn(mock(JobBehavior.class));
    when(behavior.distributeSerialBehavior()).thenReturn(mock(DistributeSerialBehavior.class));
    when(behavior.processDefinitionBehavior()).thenReturn(mock(ProcessDefinitionBehavior.class));

    final var msgCreated = new RocksdbRepositoryMessageSubscriptionCreatedApplierImpl(realRepo);
    final var msgCanceled = new RocksdbRepositoryMessageSubscriptionCancelledApplierImpl(realRepo);
    final var msgCorrelated = new RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl(realRepo);
    final var sigCreated = new RocksdbRepositorySignalCreatedApplierImpl(realRepo);
    final var sigCanceled = new RocksdbRepositorySignalCancelledApplierImpl(realRepo);
    final var sigCorrelated = new RocksdbRepositorySignalCorrelatedApplierImpl(realRepo);

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == MessageSubscriptionLifeCycle.CREATED) {
                msgCreated.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.CANCELED) {
                msgCanceled.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.CORRELATED) {
                correlatedMsgSubIds.add(key);
                msgCorrelated.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CREATED) {
                sigCreated.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CANCELED) {
                sigCanceled.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CORRELATED) {
                correlatedSigSubIds.add(key);
                sigCorrelated.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == ActivityInstanceLifeCycle.COMPLETED
                  && payload instanceof final ActivityInstanceRecord rec) {
                realRepo
                    .instanceRepository()
                    .delete(rec.getProcessInstanceId(), rec.getParentActivityInstanceId(), key);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == ActivityInstanceLifeCycle.ACTIVATING
                  && payload instanceof final ActivityInstanceRecord rec) {
                activatingActivities.add(rec);
              } else if (lc == ActivityInstanceLifeCycle.COMPLETING
                  || lc == ProcessInstanceLifeCycle.COMPLETING) {
                completingIds.add(key);
              } else if (lc == ActivityInstanceLifeCycle.ACTIVATING_AFTER) {
                activatingAfterIds.add(key);
              } else if (lc == ProcessInstanceBatchState.ACTIVATE_TERMINATE
                  && payload instanceof final ProcessInstanceBatchRecord batchRec) {
                emittedBatches.add(batchRec);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              if (lc == ActivityInstanceLifeCycle.TERMINATING) {
                terminatingIds.add(key);
              } else if (lc == ActivityInstanceLifeCycle.ACTIVATING_AFTER) {
                activatingAfterIds.add(key);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), anyLong(), anyLong(), any());
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void processLevelInterruptingMessageEventSubProcessTerminatesSiblingsAndExcludesSelf() {
    final BpmnContainer esp = messageEventSubProcess("espInt", "startInt", "cancelMsg", true);
    final BpmnContainer siblingEsp = messageEventSubProcess("espOther", "startOther", "otherMsg", false);
    processModel.attach(esp);
    processModel.attach(siblingEsp);
    processModel.addFlowElement(esp);
    processModel.addFlowElement(esp.getStartEvents().getFirst());
    processModel.addFlowElement(siblingEsp);
    processModel.addFlowElement(siblingEsp.getStartEvents().getFirst());

    final ProcessInstanceRecord pi = seedProcessInstance();
    final long siblingTaskId = Protocol.encodeShardId(2, 200L);
    seedActivity(siblingTaskId, piId, "task-1", BpmnElementType.USER_TASK);

    // 1) 流程激活：订阅两个事件子流程
    final BpmnProcessElementActivatedProcessor activatedProc =
        new BpmnProcessElementActivatedProcessor(writer);
    final BusinessLogRecord<ProcessInstanceRecord> piLog = mockLogRecord(piId, pi);
    activatedProc.process(processModel, piLog);

    final List<MessageSubscriptionRecord> subs = new ArrayList<>();
    realRepo
        .messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(piId, r -> {
          subs.add(copyMsg(r));
          return true;
        });
    assertEquals(2, subs.size());

    // 2) 中断消息到达 -> 创建 EventSubProcess 实例（载荷写入隔离作用域）、删除命中订阅
    final MessageSubscriptionCorrelateProcessor msgProc =
        new MessageSubscriptionCorrelateProcessor(writer);
    final MessageDistributeCorrelateRecord msgCmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 999L))
            .setMessageName("cancelMsg")
            .setCorrelationKey("k1")
            .setVariables(wrapArray(convertToMsgPack(Map.of("reason", "timeout"))))
            .setTenantId("t1");
    msgProc.processRecordNew(mockLogRecord(msgCmd.getDistributeMessageSubscriptionId(), msgCmd));

    assertEquals(1, activatingActivities.size());
    final ActivityInstanceRecord espRec = activatingActivities.getFirst();
    assertEquals("espInt", espRec.getActivityDefinitionKey());
    assertEquals(BpmnElementType.EVENT_SUB_PROCESS, espRec.getActivityDefinitionType());
    assertEquals(1, correlatedMsgSubIds.size());
    final ArgumentCaptor<ActivityInstanceRecord> varRec =
        ArgumentCaptor.forClass(ActivityInstanceRecord.class);
    verify(variableBehavior).variableUpdate(eq(REQ_ID), varRec.capture(), any());
    assertEquals("espInt", varRec.getValue().getActivityDefinitionKey());

    // 3) EventSubProcess.onActivating：卸载兄弟事件子流程订阅并创建排除自身的中断批
    realRepo.instanceRepository().save(espRec.getActivityInstanceId(), espRec);
    final EventSubProcessElementProcessor espProc = new EventSubProcessElementProcessor(writer);
    espProc.onActivating(esp, new ActivityContent(espRec, REQ_ID));

    final List<MessageSubscriptionRecord> remainingSubs = new ArrayList<>();
    realRepo
        .messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(piId, r -> {
          remainingSubs.add(copyMsg(r));
          return true;
        });
    assertTrue(remainingSubs.isEmpty(), "Sibling event subprocess subscription should be canceled");
    assertEquals(1, emittedBatches.size());
    final ProcessInstanceBatchRecord batch = emittedBatches.getFirst();
    assertTrue(BatchBehavior.isEventSubProcessInterruptBatch(batch));

    // 4) BatchTerminateExecutorProcessProcessor 仅终止 siblingTaskId，不终止 espRec 自身
    realRepo.batchRepository().saveOrUpdate(batch.getBatchId(), batch);
    final BatchTerminateExecutorProcessProcessor batchProc =
        new BatchTerminateExecutorProcessProcessor(writer);
    batchProc.processRecord(mockLogRecord(batch.getBatchId(), batch));
    assertEquals(List.of(siblingTaskId), terminatingIds);

    // 5) 兄弟终止后 BatchCompletedProcessor 放行 espRec ACTIVATING_AFTER
    realRepo.instanceRepository().delete(piId, piId, siblingTaskId);
    final BatchCompletedProcessor batchDoneProc = new BatchCompletedProcessor(writer);
    batchDoneProc.processRecord(mockLogRecord(batch.getBatchId(), batch));
    assertEquals(List.of(espRec.getActivityInstanceId()), activatingAfterIds);

    // 6) EventSubProcess.onCompleted -> 无剩余子节点 -> 触发流程实例 COMPLETING
    activatingActivities.clear();
    espProc.onActivated(esp, new ActivityContent(espRec, REQ_ID));
    assertEquals("startInt", activatingActivities.getFirst().getActivityDefinitionKey());

    completingIds.clear();
    espProc.onCompleted(esp, new ActivityContent(espRec, REQ_ID));
    assertEquals(List.of(piId), completingIds);
  }

  @Test
  void processLevelNonInterruptingSignalEventSubProcessFiresConcurrentlyAndCleansUpOnCompleting() {
    final BpmnContainer esp = signalEventSubProcess("espNonInt", "startNonInt", "pingSig", false);
    processModel.attach(esp);
    processModel.addFlowElement(esp);
    processModel.addFlowElement(esp.getStartEvents().getFirst());

    final ProcessInstanceRecord pi = seedProcessInstance();
    new BpmnProcessElementActivatedProcessor(writer)
        .process(processModel, mockLogRecord(piId, pi));

    final SignalSubscriptionCorrelateProcessor sigProc =
        new SignalSubscriptionCorrelateProcessor(writer);
    for (int i = 0; i < 2; i++) {
      final SignalDistributeCorrelateRecord sigCmd =
          new SignalDistributeCorrelateRecord()
              .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 950L + i))
              .setSignalName("pingSig")
              .setTenantId("t1");
      sigProc.processRecordNew(mockLogRecord(sigCmd.getDistributeSignalSubscriptionId(), sigCmd));
    }

    // 非中断型支持多次并发触发且订阅保留（无 CORRELATED）
    assertEquals(2, activatingActivities.size());
    assertTrue(correlatedSigSubIds.isEmpty());

    // 流程 COMPLETING 时卸载未决事件子流程订阅
    new BpmnProcessElementCompletingProcessor(writer)
        .process(processModel, mockLogRecord(piId, pi));
    final List<SignalSubscriptionRecord> remaining = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(piId, r -> {
          remaining.add(r);
          return true;
        });
    assertTrue(remaining.isEmpty());
  }

  @Test
  void embeddedSubProcessKeepsBoundaryOnInterruptAndWaitsForNonInterruptingEventSubProcess() {
    final BpmnContainer sub = new BpmnContainer("sub-1");
    sub.setElementType(BpmnElementType.SUB_PROCESS);
    final BpmnStartEvent subStart = new BpmnStartEvent("subStart");
    sub.addStartEvent(subStart);
    final BpmnBoundaryEvent boundary = new BpmnBoundaryEvent("bMsg");
    boundary.setMessage(msg("bMsgName", "k1"));
    sub.attach(boundary);
    final BpmnContainer intEsp = messageEventSubProcess("subEspInt", "subEspStart", "intMsg", true);
    sub.attach(intEsp);
    processModel.addFlowElement(sub);
    processModel.addFlowElement(intEsp);
    processModel.addFlowElement(intEsp.getStartEvents().getFirst());

    seedProcessInstance();
    final long subActId = Protocol.encodeShardId(2, 300L);
    final ActivityInstanceRecord subRec =
        seedActivity(subActId, piId, "sub-1", BpmnElementType.SUB_PROCESS);

    final SubProcessElementProcessor subProc = new SubProcessElementProcessor(writer);
    subProc.onActivated(sub, new ActivityContent(subRec, REQ_ID));

    // 同时存在 BOUNDARY_EVENT 与 EVENT_SUB_PROCESS 两种订阅
    final List<MessageSubscriptionType> types = new ArrayList<>();
    realRepo
        .messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(subActId, r -> {
          types.add(r.getMessageType());
          return true;
        });
    assertEquals(2, types.size());
    assertTrue(types.contains(MessageSubscriptionType.BOUNDARY_EVENT));
    assertTrue(types.contains(MessageSubscriptionType.EVENT_SUB_PROCESS));

    // 仅卸载 EVENT_SUB_PROCESS 时，父子流程的 BOUNDARY_EVENT 订阅必须保留
    catchEventBehavior.unsubscribeEventSubProcesses(subActId, REQ_ID);
    final List<MessageSubscriptionType> afterUnsub = new ArrayList<>();
    realRepo
        .messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(subActId, r -> {
          afterUnsub.add(r.getMessageType());
          return true;
        });
    assertEquals(List.of(MessageSubscriptionType.BOUNDARY_EVENT), afterUnsub);

    // 非中断子事件子流程仍在运行时，SubProcess.onCompleting 必须等待不提前收口
    final long espActId = Protocol.encodeShardId(2, 301L);
    final ActivityInstanceRecord espRec =
        seedActivity(espActId, subActId, "subEspInt", BpmnElementType.EVENT_SUB_PROCESS);
    completingIds.clear();
    subProc.onCompleting(sub, new ActivityContent(subRec, REQ_ID));
    assertTrue(completingIds.isEmpty());
    // 边界订阅也未被提前卸载
    afterUnsub.clear();
    realRepo
        .messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(subActId, r -> {
          afterUnsub.add(r.getMessageType());
          return true;
        });
    assertFalse(afterUnsub.isEmpty());

    // 最后一个事件子流程完成后 -> 触发父子流程 COMPLETING
    new EventSubProcessElementProcessor(writer)
        .onCompleted(intEsp, new ActivityContent(espRec, REQ_ID));
    assertEquals(List.of(subActId), completingIds);
  }

  @Test
  void staleProcessEventSubProcessSubscriptionCancelsCleanlyWithoutActivating() {
    final long subId = Protocol.encodeShardId(2, 777L);
    final ProcessInstanceRecord donePi = seedProcessInstance();
    donePi.setState(ProcessInstanceState.COMPLETED);
    realRepo.processInstanceRepository().save(piId, donePi);

    realRepo
        .messageEventRepository()
        .save(
            subId,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(subId)
                .setMessageName("lateMsg")
                .setCorrelationKey("k1")
                .setMessageType(MessageSubscriptionType.EVENT_SUB_PROCESS)
                .setInterrupting(true)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-esp")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(piId)
                .setActivityDefinitionKey("startLate")
                .setTenantId("t1"));

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 998L))
            .setMessageName("lateMsg")
            .setCorrelationKey("k1")
            .setTenantId("t1");
    new MessageSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(cmd.getDistributeMessageSubscriptionId(), cmd));

    assertTrue(realRepo.messageEventRepository().query(subId).isEmpty());
    assertTrue(activatingActivities.isEmpty());
    verify(variableBehavior, never()).variableUpdate(anyLong(), any(), any());
  }

  @Test
  void sameBatchSignalInterruptingEventSubProcessUnsubscribesSiblingsSynchronously() {
    final BpmnContainer esp1 = signalEventSubProcess("espSig1", "startSig1", "abortSig", true);
    final BpmnContainer esp2 = signalEventSubProcess("espSig2", "startSig2", "abortSig", true);
    processModel.attach(esp1);
    processModel.attach(esp2);
    processModel.addFlowElement(esp1);
    processModel.addFlowElement(esp1.getStartEvents().getFirst());
    processModel.addFlowElement(esp2);
    processModel.addFlowElement(esp2.getStartEvents().getFirst());

    final ProcessInstanceRecord pi = seedProcessInstance();
    new BpmnProcessElementActivatedProcessor(writer)
        .process(processModel, mockLogRecord(piId, pi));

    final List<SignalSubscriptionRecord> before = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            piId,
            r -> {
              final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
              copy.cloneFrom(r);
              before.add(copy);
              return true;
            });
    assertEquals(2, before.size());

    final SignalDistributeCorrelateRecord sigCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 970L))
            .setSignalName("abortSig")
            .setTenantId("t1");
    new SignalSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(sigCmd.getDistributeSignalSubscriptionId(), sigCmd));

    assertEquals(1, activatingActivities.size());
    assertEquals(1, correlatedSigSubIds.size());
    final List<SignalSubscriptionRecord> after = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            piId,
            r -> {
              after.add(r);
              return true;
            });
    assertTrue(after.isEmpty(), "Both sibling event subprocess subscriptions must be gone");
  }

  @Test
  void eventSubProcessOnCompletingWaitsForRunningChildActivitiesAndNestedHandlers() {
    final BpmnContainer esp = signalEventSubProcess("espParent", "startEsp", "pSig", true);
    final BpmnContainer nestedEsp = signalEventSubProcess("espNested", "startNested", "nSig", false);
    esp.attach(nestedEsp);
    processModel.addFlowElement(esp);
    processModel.addFlowElement(esp.getStartEvents().getFirst());
    processModel.addFlowElement(nestedEsp);
    processModel.addFlowElement(nestedEsp.getStartEvents().getFirst());

    seedProcessInstance();
    final long espActId = Protocol.encodeShardId(2, 400L);
    final ActivityInstanceRecord espRec =
        seedActivity(espActId, piId, "espParent", BpmnElementType.EVENT_SUB_PROCESS);

    final EventSubProcessElementProcessor espProc = new EventSubProcessElementProcessor(writer);
    espProc.onActivated(esp, new ActivityContent(espRec, REQ_ID));

    // 子节点仍在运行 -> onCompleting 必须等待且不卸载嵌套订阅
    final long childId = Protocol.encodeShardId(2, 401L);
    seedActivity(childId, espActId, "nestedTask", BpmnElementType.USER_TASK);
    completingIds.clear();
    espProc.onCompleting(esp, new ActivityContent(espRec, REQ_ID));
    assertTrue(completingIds.isEmpty());
    final List<SignalSubscriptionRecord> subs = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            espActId,
            r -> {
              subs.add(r);
              return true;
            });
    assertEquals(1, subs.size());

    // 子节点结束后 -> onCompleting 正常卸载嵌套订阅并推进
    realRepo.instanceRepository().delete(piId, espActId, childId);
    espProc.onCompleting(esp, new ActivityContent(espRec, REQ_ID));
    subs.clear();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            espActId,
            r -> {
              subs.add(r);
              return true;
            });
    assertTrue(subs.isEmpty());
  }

  private ProcessInstanceRecord seedProcessInstance() {
    final ProcessInstanceRecord pi =
        new ProcessInstanceRecord()
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setProcessDefinitionId(DEF_ID)
            .setProcessDefinitionKey("proc-esp")
            .setTenantId("t1")
            .setState(ProcessInstanceState.ACTIVATED)
            .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATED);
    realRepo.processInstanceRepository().save(piId, pi);
    return pi;
  }

  private ActivityInstanceRecord seedActivity(
      final long actId, final long parentId, final String defKey, final BpmnElementType type) {
    final ActivityInstanceRecord rec =
        new ActivityInstanceRecord()
            .setActivityInstanceId(actId)
            .setParentActivityInstanceId(parentId)
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setProcessDefinitionId(DEF_ID)
            .setProcessDefinitionKey("proc-esp")
            .setActivityDefinitionKey(defKey)
            .setActivityDefinitionType(type)
            .setTenantId("t1")
            .setState(ActivityInstanceState.ACTIVE)
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    realRepo.instanceRepository().save(actId, rec);
    return rec;
  }

  private static BpmnContainer messageEventSubProcess(
      final String id, final String startId, final String msgName, final boolean interrupting) {
    final BpmnContainer esp = new BpmnContainer(id);
    esp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent start = new BpmnStartEvent(startId);
    start.setInterrupting(interrupting);
    start.setEventSubProcessId(id);
    start.setMessage(msg(msgName, "k1"));
    esp.addStartEvent(start);
    return esp;
  }

  private static BpmnContainer signalEventSubProcess(
      final String id, final String startId, final String sigName, final boolean interrupting) {
    final BpmnContainer esp = new BpmnContainer(id);
    esp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent start = new BpmnStartEvent(startId);
    start.setInterrupting(interrupting);
    start.setEventSubProcessId(id);
    final BpmnSignal sig = new BpmnSignal(sigName + "-id");
    sig.setSignalName(sigName);
    start.setSignal(sig);
    esp.addStartEvent(start);
    return esp;
  }

  private static BpmnMessage msg(final String name, final String corrKey) {
    final BpmnMessage msg = new BpmnMessage(name + "-id");
    msg.setMessageName(name);
    final ScriptExpression expr = mock(ScriptExpression.class);
    when(expr.evaluateString(any())).thenReturn(Either.right(corrKey));
    msg.setCorrelationKeyExpression(expr);
    return msg;
  }

  private static MessageSubscriptionRecord copyMsg(final MessageSubscriptionRecord src) {
    return new MessageSubscriptionRecord()
        .setMessageSubscriptionId(src.getMessageSubscriptionId())
        .setMessageName(src.getMessageNameBuffer())
        .setMessageType(src.getMessageType())
        .setCorrelationKey(src.getCorrelationKeyBuffer())
        .setInterrupting(src.isInterrupting())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setActivityInstanceId(src.getActivityInstanceId())
        .setTenantId(src.getTenantIdBuffer());
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> mockLogRecord(
      final long key, final T value) {
    final BusinessLogRecord<T> logRecord = mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(key);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(value);
    return logRecord;
  }
}
