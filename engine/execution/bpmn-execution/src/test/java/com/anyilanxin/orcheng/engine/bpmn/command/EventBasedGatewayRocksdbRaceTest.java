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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.gateway.EventBasedGatewayElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.processor.TimerTriggerProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.BpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.timer.applier.impl.RocksdbRepositoryTimerCancelApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.timer.applier.impl.RocksdbRepositoryTimerTriggeredApplierImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

/** 真实 RocksDB 竞态测试：EventBasedGateway 下 Message / Timer / Signal 谁先到谁胜出并清理兄弟分支。 */
class EventBasedGatewayRocksdbRaceTest {
  private static final long DEF_ID = 10L;
  private static final long REQ_ID = 77L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private LogEventWriter writer;
  private VariableBehavior variableBehavior;
  private TimerDueDateChecker dueDateChecker;
  private AtomicLong idSeq;
  private long gatewayActId;
  private long piId;
  private long msgSubId;
  private long sigSubId;
  private long timerId;
  private List<Long> canceledIds;
  private List<ActivityInstanceRecord> activatingBranches;
  private List<Long> completingGateways;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("ebg-live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, partitionShards, null, new SimpleMeterRegistry())
            .create();

    idSeq = new AtomicLong(500L);
    gatewayActId = Protocol.encodeShardId(2, 101L);
    piId = Protocol.encodeShardId(2, 201L);
    msgSubId = Protocol.encodeShardId(2, 301L);
    sigSubId = Protocol.encodeShardId(2, 302L);
    timerId = Protocol.encodeShardId(2, 303L);
    canceledIds = new ArrayList<>();
    activatingBranches = new ArrayList<>();
    completingGateways = new ArrayList<>();

    // 准备真实 bpmnResource runtime stub（仅替换查询入口，其余全部走真实 RocksDB）
    final BpmnProcess process = mock(BpmnProcess.class);
    final BpmnCatchEventElement msgCatch = new BpmnCatchEventElement("catchMsg");
    msgCatch.setConnectedToEventBasedGateway(true);
    final BpmnCatchEventElement timerCatch = new BpmnCatchEventElement("catchTimer");
    timerCatch.setConnectedToEventBasedGateway(true);
    final BpmnCatchEventElement sigCatch = new BpmnCatchEventElement("catchSig");
    sigCatch.setConnectedToEventBasedGateway(true);
    final BpmnCatchEventElement sigCatch2 = new BpmnCatchEventElement("catchSig2");
    sigCatch2.setConnectedToEventBasedGateway(true);
    when(process.getElementById("catchMsg", BpmnCatchEventElement.class)).thenReturn(msgCatch);
    when(process.getElementById("catchTimer", BpmnCatchEventElement.class)).thenReturn(timerCatch);
    when(process.getElementById("catchSig", BpmnCatchEventElement.class)).thenReturn(sigCatch);
    when(process.getElementById("catchSig2", BpmnCatchEventElement.class)).thenReturn(sigCatch2);

    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    when(runtime.executableProcess()).thenReturn(process);

    final BpmnResourceRepository bpmnRepo = mock(BpmnResourceRepository.class);
    when(bpmnRepo.getRuntime(DEF_ID)).thenReturn(runtime);

    final BusinessRepository repoSpy = org.mockito.Mockito.spy(realRepo);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    variableBehavior = mock(VariableBehavior.class);
    dueDateChecker = mock(TimerDueDateChecker.class);
    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    final TimerDueDateChecker gateChecker = mock(TimerDueDateChecker.class);
    when(gateChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.timerChecker()).thenReturn(gateChecker);
    when(writer.millis()).thenReturn(10000L);
    when(writer.nextShardKey(anyLong())).thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));

    final CatchEventBehavior realCatch =
        new CatchEventBehavior(writer, variableBehavior, dueDateChecker, mock(JobBehavior.class));
    when(behavior.catchEvent()).thenReturn(realCatch);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.distributeSerialBehavior()).thenReturn(mock(DistributeSerialBehavior.class));
    when(behavior.activityInstanceBehavior()).thenReturn(mock(ActivityInstanceBehavior.class));
    when(behavior.batchBehavior()).thenReturn(mock(BatchBehavior.class));

    // 真实 applier：addEvent 同步变更 RocksDB，还原引擎事务语义
    final var msgCorrelated = new RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl(realRepo);
    final var msgCanceled = new RocksdbRepositoryMessageSubscriptionCancelledApplierImpl(realRepo);
    final var sigCorrelated = new RocksdbRepositorySignalCorrelatedApplierImpl(realRepo);
    final var sigCanceled = new RocksdbRepositorySignalCancelledApplierImpl(realRepo);
    final var timerTriggered = new RocksdbRepositoryTimerTriggeredApplierImpl(realRepo);
    final var timerCanceled = new RocksdbRepositoryTimerCancelApplierImpl(realRepo);

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == MessageSubscriptionLifeCycle.CORRELATED) {
                msgCorrelated.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.CANCELED) {
                canceledIds.add(key);
                msgCanceled.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CORRELATED) {
                sigCorrelated.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CANCELED) {
                canceledIds.add(key);
                sigCanceled.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == TimerLifeCycle.TRIGGERED) {
                timerTriggered.applyState(key, (TimerEventRecord) payload);
              } else if (lc == TimerLifeCycle.CANCELED) {
                canceledIds.add(key);
                timerCanceled.applyState(key, (TimerEventRecord) payload);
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
                activatingBranches.add(rec);
              } else if (lc == ActivityInstanceLifeCycle.COMPLETING) {
                completingGateways.add(key);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    seedGatewayAndSubscriptions();
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void messageWinsCancelsTimerAndSignalAndWritesPayloadToWinningBranchScope() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);
    final DirectBuffer payload = wrapArray(convertToMsgPack(Map.of("paid", true)));
    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 999L))
            .setMessageName("payMsg")
            .setCorrelationKey("ord-1")
            .setVariables(payload)
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(cmd.getDistributeMessageSubscriptionId());
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    assertTrue(realRepo.messageEventRepository().query(msgSubId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigSubId).isEmpty());
    assertNull(realRepo.timerEventRepository().query(timerId));
    assertEquals(2, canceledIds.size());
    assertTrue(canceledIds.containsAll(List.of(timerId, sigSubId)));

    assertEquals(1, activatingBranches.size());
    assertEquals("catchMsg", activatingBranches.getFirst().getActivityDefinitionKey());
    assertEquals(List.of(gatewayActId), completingGateways);

    final ArgumentCaptor<ActivityInstanceRecord> varRecCaptor =
        ArgumentCaptor.forClass(ActivityInstanceRecord.class);
    verify(variableBehavior).variableUpdate(eq(REQ_ID), varRecCaptor.capture(), any());
    assertEquals("catchMsg", varRecCaptor.getValue().getActivityDefinitionKey());
  }

  @Test
  void timerWinsCancelsMessageAndSignalWithoutVariableUpdate() {
    final TimerTriggerProcessor processor = new TimerTriggerProcessor(writer);
    final TimerEventRecord cmd = new TimerEventRecord().setTimerId(timerId).setDueDate(9999L);
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<TimerEventRecord> logRecord = mock(BusinessLogRecord.class);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecord(logRecord);

    assertNull(realRepo.timerEventRepository().query(timerId));
    assertTrue(realRepo.messageEventRepository().query(msgSubId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigSubId).isEmpty());
    assertEquals(2, canceledIds.size());
    assertTrue(canceledIds.containsAll(List.of(msgSubId, sigSubId)));

    assertEquals(1, activatingBranches.size());
    assertEquals("catchTimer", activatingBranches.getFirst().getActivityDefinitionKey());
    assertEquals(List.of(gatewayActId), completingGateways);
    verify(variableBehavior, never()).variableUpdate(anyLong(), any(), any());
  }

  @Test
  void signalWinsGuardsAgainstDoubleFireWithinSameBroadcastAndCancelsSiblings() {
    // 追加第二个同信号分支，验证同批广播只触发一次
    final long sigSubId2 = Protocol.encodeShardId(2, 304L);
    realRepo
        .signalEventRepository()
        .save(
            sigSubId2,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(sigSubId2)
                .setSignalName("cancelSig")
                .setSignalType(SignalSubscriptionType.ACTIVITY)
                .setInterrupting(true)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-ebg")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(gatewayActId)
                .setActivityDefinitionKey("catchSig2")
                .setTenantId("t1"));

    final SignalSubscriptionCorrelateProcessor processor =
        new SignalSubscriptionCorrelateProcessor(writer);
    final DirectBuffer payload = wrapArray(convertToMsgPack(Map.of("reason", "user")));
    final SignalDistributeCorrelateRecord cmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 998L))
            .setSignalName("cancelSig")
            .setVariables(payload)
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(cmd.getDistributeSignalSubscriptionId());
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    assertTrue(realRepo.signalEventRepository().query(sigSubId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigSubId2).isEmpty());
    assertTrue(realRepo.messageEventRepository().query(msgSubId).isEmpty());
    assertNull(realRepo.timerEventRepository().query(timerId));

    assertEquals(1, activatingBranches.size());
    assertTrue(
        List.of("catchSig", "catchSig2")
            .contains(activatingBranches.getFirst().getActivityDefinitionKey()));
    assertEquals(List.of(gatewayActId), completingGateways);
    verify(variableBehavior).variableUpdate(eq(REQ_ID), any(), any());
  }

  @Test
  void gatewayTerminatingCancelsAllPendingTimerMessageAndSignalSubscriptions() {
    final EventBasedGatewayElementProcessor processor =
        new EventBasedGatewayElementProcessor(writer);
    final ActivityInstanceRecord gatewayRecord =
        realRepo.instanceRepository().getRecord(gatewayActId);
    processor.onTerminating(null, new ActivityContent(gatewayRecord, REQ_ID));

    assertTrue(realRepo.messageEventRepository().query(msgSubId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigSubId).isEmpty());
    assertNull(realRepo.timerEventRepository().query(timerId));
    assertEquals(3, canceledIds.size());
    assertTrue(canceledIds.containsAll(List.of(timerId, msgSubId, sigSubId)));
  }

  private void seedGatewayAndSubscriptions() {
    realRepo
        .instanceRepository()
        .save(
            gatewayActId,
            new ActivityInstanceRecord()
                .setActivityInstanceId(gatewayActId)
                .setProcessInstanceId(piId)
                .setRootProcessInstanceId(piId)
                .setParentActivityInstanceId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-ebg")
                .setActivityDefinitionKey("ebg-1")
                .setActivityDefinitionType(BpmnElementType.EVENT_BASED_GATEWAY)
                .setTenantId("t1")
                .setState(ActivityInstanceState.ACTIVE)
                .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));

    realRepo
        .messageEventRepository()
        .save(
            msgSubId,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(msgSubId)
                .setMessageName("payMsg")
                .setCorrelationKey("ord-1")
                .setMessageType(MessageSubscriptionType.ACTIVITY)
                .setInterrupting(true)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-ebg")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(gatewayActId)
                .setActivityDefinitionKey("catchMsg")
                .setTenantId("t1"));

    realRepo
        .signalEventRepository()
        .save(
            sigSubId,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(sigSubId)
                .setSignalName("cancelSig")
                .setSignalType(SignalSubscriptionType.ACTIVITY)
                .setInterrupting(true)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-ebg")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(gatewayActId)
                .setActivityDefinitionKey("catchSig")
                .setTenantId("t1"));

    realRepo
        .timerEventRepository()
        .save(
            timerId,
            new TimerEventRecord()
                .setTimerId(timerId)
                .setTimerElementType(TimerElementType.ACTIVITY)
                .setTimerType("DURATION")
                .setTimerContent("PT10M")
                .setInterrupting(true)
                .setDueDate(9999L)
                .setStartTime(1000L)
                .setState(TimerState.CREATED)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-ebg")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(gatewayActId)
                .setActivityDefinitionKey("catchTimer")
                .setTenantId("t1"));
  }
}
