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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.AuthorizationCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.serial.processor.DistributeSerialAckProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.serial.processor.DistributeSerialDistributeStartProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.message.processor.MessageCorrelationApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.signal.processor.SignalCorrelationApiProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.serial.DistributeSerialRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.serial.DistributeSerialLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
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
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.MutableDistributeSerialRepository;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageDistributeCorrelateCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageDistributeConfirmedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageDistributeCorrelateCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageDistributeCorrelateCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageDistributeCorrelateFailApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeConfirmedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeCorrelateCorrelatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeCorrelateCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeCorrelateFailApplierImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.collections.IntHashSet;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/** Phase 3 真实 RocksDB 回归测试：跨分区重试幂等、Signal 并行扇出、分区内高扇出批驱动、鉴权与 Raft wire 重放。 */
class MessageAndSignalPhase3ReliabilityTest {
  private static final long DEF_ID = 10L;
  private static final long REQ_ID = 700L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private BusinessRepository repoSpy;
  private LogEventWriter writer;
  private DistributeSerialBehavior distBehavior;
  private AtomicLong idSeq;
  private List<ActivityInstanceRecord> activatingActivities;
  private List<Long> completingActivities;
  private record ContinuationCmd(
      long key, long opRef, long batchOpRef, SignalDistributeCorrelateRecord payload) {}

  private List<ContinuationCmd> continuations;
  private List<MessageSubscriptionRecord> correlatedMessages;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("p3-live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, partitionShards, null, new SimpleMeterRegistry())
            .create();

    final BpmnProcess model = new BpmnProcess("proc-p3");
    final BpmnContainer esp = new BpmnContainer("espNonInt");
    esp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent espStart = new BpmnStartEvent("espStart");
    espStart.setInterrupting(false);
    espStart.setEventSubProcessId("espNonInt");
    esp.addStartEvent(espStart);
    model.addFlowElement(esp);
    model.addFlowElement(espStart);

    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    when(runtime.executableProcess()).thenReturn(model);
    final BpmnResourceRepository bpmnRepo = mock(BpmnResourceRepository.class);
    when(bpmnRepo.getRuntime(DEF_ID)).thenReturn(runtime);

    repoSpy = spy(realRepo);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    idSeq = new AtomicLong(1000L);
    activatingActivities = new ArrayList<>();
    completingActivities = new ArrayList<>();
    continuations = new ArrayList<>();
    correlatedMessages = new ArrayList<>();

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    final TimerDueDateChecker timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    distBehavior = mock(DistributeSerialBehavior.class);
    final VariableBehavior varBehavior = mock(VariableBehavior.class);
    final CatchEventBehavior catchBehavior = mock(CatchEventBehavior.class);

    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.nextShardKey()).thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));

    when(behavior.variableBehavior()).thenReturn(varBehavior);
    when(behavior.catchEvent()).thenReturn(catchBehavior);
    when(behavior.distributeSerialBehavior()).thenReturn(distBehavior);
    when(behavior.processDefinitionBehavior()).thenReturn(mock(ProcessDefinitionBehavior.class));

    final var msgDistCreated =
        new RocksdbRepositoryMessageDistributeCorrelateCreatedApplierImpl(realRepo);
    final var msgDistConfirmed =
        new RocksdbRepositoryMessageDistributeConfirmedApplierImpl(realRepo);
    final var msgDistCorrelated =
        new RocksdbRepositoryMessageDistributeCorrelateCorrelatedApplierImpl(realRepo);
    final var msgDistFailed =
        new RocksdbRepositoryMessageDistributeCorrelateFailApplierImpl(realRepo);
    final var msgCorrelated = new RocksdbRepositoryMessageSubscriptionCorrelatedApplierImpl(realRepo);
    final var sigDistCreated =
        new RocksdbRepositorySignalDistributeCorrelateCreatedApplierImpl(realRepo);
    final var sigDistConfirmed =
        new RocksdbRepositorySignalDistributeConfirmedApplierImpl(realRepo);
    final var sigDistCorrelated =
        new RocksdbRepositorySignalDistributeCorrelateCorrelatedApplierImpl(realRepo);
    final var sigDistFailed =
        new RocksdbRepositorySignalDistributeCorrelateFailApplierImpl(realRepo);
    final var sigCorrelated = new RocksdbRepositorySignalCorrelatedApplierImpl(realRepo);

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == MessageDistributeCorrelateLifeCycle.CREATED) {
                msgDistCreated.applyState(key, (MessageDistributeCorrelateRecord) payload);
              } else if (lc == MessageDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED) {
                msgDistConfirmed.applyState(key, (MessageDistributeCorrelateRecord) payload);
              } else if (lc == MessageDistributeCorrelateLifeCycle.CORRELATED) {
                msgDistCorrelated.applyState(key, (MessageDistributeCorrelateRecord) payload);
              } else if (lc == MessageDistributeCorrelateLifeCycle.FAILED) {
                msgDistFailed.applyState(key, (MessageDistributeCorrelateRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.CORRELATED) {
                final MessageSubscriptionRecord copy = new MessageSubscriptionRecord();
                final MessageSubscriptionRecord src = (MessageSubscriptionRecord) payload;
                copy.setMessageSubscriptionId(src.getMessageSubscriptionId())
                    .setCorrelationProcessInstanceId(src.getCorrelationProcessInstanceId())
                    .setCorrelationActivityInstanceId(src.getCorrelationActivityInstanceId());
                correlatedMessages.add(copy);
                msgCorrelated.applyState(key, src);
              } else if (lc == SignalDistributeCorrelateLifeCycle.CREATED) {
                sigDistCreated.applyState(key, (SignalDistributeCorrelateRecord) payload);
              } else if (lc == SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED) {
                sigDistConfirmed.applyState(key, (SignalDistributeCorrelateRecord) payload);
              } else if (lc == SignalDistributeCorrelateLifeCycle.CORRELATED) {
                sigDistCorrelated.applyState(key, (SignalDistributeCorrelateRecord) payload);
              } else if (lc == SignalDistributeCorrelateLifeCycle.FAILED) {
                sigDistFailed.applyState(key, (SignalDistributeCorrelateRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CORRELATED) {
                sigCorrelated.applyState(key, (SignalSubscriptionRecord) payload);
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
              } else if (lc == ActivityInstanceLifeCycle.COMPLETING) {
                completingActivities.add(key);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final long opRef = inv.getArgument(3);
              final long batchOpRef = inv.getArgument(4);
              final Object payload = inv.getArgument(5);
              if (lc == SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE
                  && payload instanceof final SignalDistributeCorrelateRecord cont) {
                continuations.add(new ContinuationCmd(key, opRef, batchOpRef, cont));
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
  void messageCrossPartitionRetryIsIdempotentAndDoesNotDoubleFireNonInterruptingHandler() {
    final long piId = Protocol.encodeShardId(2, 100L);
    final long subId = Protocol.encodeShardId(2, 101L);
    final long sourceCorrelateId = Protocol.encodeShardId(1, 400L); // M
    final long distId = Protocol.encodeShardId(1, 500L); // D (M != D)
    final MessageSubscriptionCorrelateProcessor proc =
        new MessageSubscriptionCorrelateProcessor(writer);
    // 源分区先落 M（此时目标订阅尚未在源分区）
    final MessageDistributeCorrelateRecord sourceCmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(sourceCorrelateId)
            .setMessageName("repeatMsg")
            .setCorrelationKey("k1")
            .setTenantId("t1");
    proc.processRecordNew(mockLogRecord(sourceCorrelateId, -1L, sourceCmd));

    seedProcessInstance(piId);
    realRepo
        .messageEventRepository()
        .save(
            subId,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(subId)
                .setMessageName("repeatMsg")
                .setCorrelationKey("k1")
                .setMessageType(MessageSubscriptionType.EVENT_SUB_PROCESS)
                .setInterrupting(false)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-p3")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(piId)
                .setActivityDefinitionKey("espStart")
                .setTenantId("t1"));

    // 目标分区接收 (key=M, opRef=D)
    final MessageDistributeCorrelateRecord distCmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(sourceCorrelateId)
            .setMessageName("repeatMsg")
            .setCorrelationKey("k1")
            .setTenantId("t1");
    final BusinessLogRecord<MessageDistributeCorrelateRecord> distLog =
        mockLogRecord(sourceCorrelateId, distId, distCmd);

    // 首次投递触发 1 次，并回 OK ACK（保留原键 M）
    proc.processRecordDistribute(distLog);
    assertEquals(1, activatingActivities.size());
    final ArgumentCaptor<MessageDistributeCorrelateRecord> ackCaptor =
        ArgumentCaptor.forClass(MessageDistributeCorrelateRecord.class);
    verify(distBehavior, times(1)).distributeSerialOkAck(eq(proc), eq(distLog), ackCaptor.capture());
    assertEquals(
        sourceCorrelateId, ackCaptor.getAllValues().getLast().getDistributeMessageSubscriptionId());

    // UDP 丢 ACK 重投同一 (M, D) -> 幂等回放 OK ACK 且保留原键 M，严禁再次触发
    proc.processRecordDistribute(distLog);
    assertEquals(1, activatingActivities.size());
    verify(distBehavior, times(2)).distributeSerialOkAck(eq(proc), eq(distLog), ackCaptor.capture());
    final MessageDistributeCorrelateRecord replayed = ackCaptor.getAllValues().getLast();
    assertEquals(sourceCorrelateId, replayed.getDistributeMessageSubscriptionId());

    // 源分区收 ACK Confirm -> Complete Confirm 闭环，终态必须发射 CORRELATED（applier 清理 M）而非 FAILED
    proc.processRecordDistributeAckConfirm(mockLogRecord(sourceCorrelateId, distId, replayed));
    proc.processRecordDistributeCompleteConfirm(
        mockLogRecord(sourceCorrelateId, distId, new MessageDistributeCorrelateRecord()));
    verify(writer)
        .addEvent(
            eq(sourceCorrelateId),
            eq(MessageDistributeCorrelateLifeCycle.CORRELATED),
            anyLong(),
            any());
    verify(writer, never())
        .addEvent(
            eq(sourceCorrelateId),
            eq(MessageDistributeCorrelateLifeCycle.FAILED),
            anyLong(),
            any());
    assertTrue(realRepo.messageEventRepository().queryCorrelate(sourceCorrelateId).isEmpty());
  }

  @Test
  void messageActivityCorrelationPopulatesCorrelationIdsForSink() {
    final long piId = Protocol.encodeShardId(2, 120L);
    final long actId = Protocol.encodeShardId(2, 121L);
    final long subId = Protocol.encodeShardId(2, 122L);
    seedProcessInstance(piId);
    realRepo
        .instanceRepository()
        .save(
            actId,
            new ActivityInstanceRecord()
                .setActivityInstanceId(actId)
                .setParentActivityInstanceId(piId)
                .setProcessInstanceId(piId)
                .setRootProcessInstanceId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-p3")
                .setActivityDefinitionKey("catch-1")
                .setActivityDefinitionType(BpmnElementType.INTERMEDIATE_CATCH_EVENT)
                .setTenantId("t1")
                .setState(ActivityInstanceState.ACTIVE)
                .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));
    realRepo
        .messageEventRepository()
        .save(
            subId,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(subId)
                .setMessageName("sinkMsg")
                .setCorrelationKey("k2")
                .setMessageType(MessageSubscriptionType.ACTIVITY)
                .setInterrupting(true)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-p3")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(actId)
                .setActivityDefinitionKey("catch-1")
                .setTenantId("t1"));

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 999L))
            .setMessageName("sinkMsg")
            .setCorrelationKey("k2")
            .setTenantId("t1");
    new MessageSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(cmd.getDistributeMessageSubscriptionId(), -1L, cmd));

    assertEquals(1, correlatedMessages.size());
    assertEquals(piId, correlatedMessages.getFirst().getCorrelationProcessInstanceId());
    assertEquals(actId, correlatedMessages.getFirst().getCorrelationActivityInstanceId());
  }

  @Test
  void signalCrossPartitionRetryIsIdempotentAndReplaysDetails() {
    final long piId = Protocol.encodeShardId(2, 130L);
    final long subId = Protocol.encodeShardId(2, 131L);
    final long sourceCorrelateId = Protocol.encodeShardId(1, 410L); // M
    final long distId = Protocol.encodeShardId(1, 510L); // D (M != D)
    final MutableDistributeSerialRepository distRepo =
        mock(MutableDistributeSerialRepository.class);
    when(repoSpy.distributeSerialRepository()).thenReturn(distRepo);
    when(distRepo.haveDistributeAck(distId)).thenReturn(false);

    final SignalSubscriptionCorrelateProcessor proc =
        new SignalSubscriptionCorrelateProcessor(writer);
    // 源分区先落 M（此时目标订阅尚未在源分区）
    final SignalDistributeCorrelateRecord sourceCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(sourceCorrelateId)
            .setSignalName("repeatSig")
            .setTenantId("t1");
    proc.processRecordNew(mockLogRecord(sourceCorrelateId, -1L, sourceCmd));

    seedProcessInstance(piId);
    realRepo
        .signalEventRepository()
        .save(
            subId,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(subId)
                .setSignalName("repeatSig")
                .setSignalType(SignalSubscriptionType.EVENT_SUB_PROCESS)
                .setInterrupting(false)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-p3")
                .setProcessInstanceId(piId)
                .setActivityInstanceId(piId)
                .setActivityDefinitionKey("espStart")
                .setTenantId("t1"));

    final SignalDistributeCorrelateRecord distCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(sourceCorrelateId)
            .setSignalName("repeatSig")
            .setTenantId("t1");
    final BusinessLogRecord<SignalDistributeCorrelateRecord> distLog =
        mockLogRecord(sourceCorrelateId, distId, distCmd);

    proc.processRecordDistribute(distLog);
    assertEquals(1, activatingActivities.size());
    final ArgumentCaptor<SignalDistributeCorrelateRecord> ackCaptor =
        ArgumentCaptor.forClass(SignalDistributeCorrelateRecord.class);
    verify(distBehavior, times(1)).distributeSerialOkAck(eq(proc), eq(distLog), ackCaptor.capture());
    assertEquals(
        sourceCorrelateId, ackCaptor.getAllValues().getLast().getDistributeSignalSubscriptionId());

    // 丢 ACK 重投 -> 幂等回放 OK ACK 且附带明细与原键 M，不重复触发
    proc.processRecordDistribute(distLog);
    assertEquals(1, activatingActivities.size());
    verify(distBehavior, times(2)).distributeSerialOkAck(eq(proc), eq(distLog), ackCaptor.capture());
    final SignalDistributeCorrelateRecord replayed = ackCaptor.getAllValues().getLast();
    assertEquals(sourceCorrelateId, replayed.getDistributeSignalSubscriptionId());
    assertEquals(1, replayed.subscriptionRecord().size());

    // 源分区收 ACK Confirm -> Complete Confirm 闭环，终态必须发射 CORRELATED（applier 清理 M）而非 FAILED
    proc.processRecordDistributeAckConfirm(mockLogRecord(sourceCorrelateId, distId, replayed));
    verify(distBehavior, times(1))
        .distributeSerialConfirmResult(any(), eq(DistributeSerialLifeCycle.DISTRIBUTE_COMPLETE));
    proc.processRecordDistributeCompleteConfirm(
        mockLogRecord(sourceCorrelateId, distId, new SignalDistributeCorrelateRecord()));
    verify(writer)
        .addEvent(
            eq(sourceCorrelateId),
            eq(SignalDistributeCorrelateLifeCycle.CORRELATED),
            anyLong(),
            any());
    verify(writer, never())
        .addEvent(
            eq(sourceCorrelateId),
            eq(SignalDistributeCorrelateLifeCycle.FAILED),
            anyLong(),
            any());
    assertTrue(realRepo.signalEventRepository().queryCorrelate(sourceCorrelateId).isEmpty());
  }

  @Test
  void signalDistributeFansOutInParallelAndWaitsForRemainingAcks() {
    final MutableDistributeSerialRepository distRepo =
        mock(MutableDistributeSerialRepository.class);
    when(repoSpy.distributeSerialRepository()).thenReturn(distRepo);
    final long sourceCorrelateId = 777L;
    final long distId = 888L;
    final DistributeSerialRecord distRec =
        new DistributeSerialRecord()
            .setDistributeId(distId)
            .setDistributeRecordValueType(ValueType.SIGNAL_DISTRIBUTE_CORRELATE)
            .setDistributeRecordLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE);
    when(distRepo.getDistributeRemainIndex(distId)).thenReturn(List.of(2, 3, 4));
    final IntHashSet active = new IntHashSet();
    active.add(2);
    active.add(4); // 分区 3 已离线/缩容
    when(writer.getActivityPartitionIds()).thenReturn(active);

    new DistributeSerialDistributeStartProcessor(writer)
        .processRecord(mockLogRecord(distId, -1L, distRec));
    verify(distBehavior).distributeSerial(distRec, 2);
    verify(distBehavior).distributeSerial(distRec, 4);
    verify(distBehavior, never()).distributeSerial(any(), eq(3));
    verify(writer, times(1))
        .addEvent(eq(distId), eq(DistributeSerialLifeCycle.DISTRIBUTE_CONTINUED), anyLong(), any());

    // Fail ACK 到达时若仍有其他分区在途，不重复触发 DISTRIBUTE_START
    when(distRepo.getDistribute(distId)).thenReturn(distRec);
    when(distRepo.haveDistributeAck(distId)).thenReturn(true);
    final DistributeSerialRecord ack =
        new DistributeSerialRecord()
            .setDistributeId(distId)
            .setCurrentDistributeShardId(2)
            .setDistributeAckSuccess(false);
    new DistributeSerialAckProcessor(writer).processRecord(mockLogRecord(distId, -1L, ack));
    verify(writer, never())
        .addCommand(eq(distId), eq(DistributeSerialLifeCycle.DISTRIBUTE_START), anyLong(), any());

    // OK ACK 经 AckConfirm：仍有在途分区时既不发 DISTRIBUTE_START 也不提前发 DISTRIBUTE_COMPLETE
    final SignalSubscriptionCorrelateProcessor sigProc =
        new SignalSubscriptionCorrelateProcessor(writer);
    final SignalDistributeCorrelateRecord okPayload =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(sourceCorrelateId)
            .setSignalName("fanSig")
            .setTenantId("t1");
    sigProc.processRecordDistributeAckConfirm(mockLogRecord(sourceCorrelateId, distId, okPayload));
    verify(distBehavior, never())
        .distributeSerialConfirmResult(any(), eq(DistributeSerialLifeCycle.DISTRIBUTE_START));
    verify(distBehavior, never())
        .distributeSerialConfirmResult(any(), eq(DistributeSerialLifeCycle.DISTRIBUTE_COMPLETE));

    // 最后一个 OK ACK 到齐：直接发 DISTRIBUTE_COMPLETE 收口（绝不发 DISTRIBUTE_START）
    when(distRepo.haveDistributeAck(distId)).thenReturn(false);
    sigProc.processRecordDistributeAckConfirm(mockLogRecord(sourceCorrelateId, distId, okPayload));
    verify(distBehavior, never())
        .distributeSerialConfirmResult(any(), eq(DistributeSerialLifeCycle.DISTRIBUTE_START));
    verify(distBehavior, times(1))
        .distributeSerialConfirmResult(any(), eq(DistributeSerialLifeCycle.DISTRIBUTE_COMPLETE));
  }

  @Test
  void signalHighFanoutProcessesBoundedCursorChunksAcrossThreeBatches() {
    final int total = 250;
    final long piId = Protocol.encodeShardId(2, 200L);
    seedProcessInstance(piId);
    for (int i = 0; i < total; i++) {
      final long actId = Protocol.encodeShardId(2, 1000L + i);
      final long subId = Protocol.encodeShardId(2, 2000L + i);
      realRepo
          .instanceRepository()
          .save(
              actId,
              new ActivityInstanceRecord()
                  .setActivityInstanceId(actId)
                  .setParentActivityInstanceId(piId)
                  .setProcessInstanceId(piId)
                  .setRootProcessInstanceId(piId)
                  .setProcessDefinitionId(DEF_ID)
                  .setProcessDefinitionKey("proc-p3")
                  .setActivityDefinitionKey("c-" + i)
                  .setActivityDefinitionType(BpmnElementType.INTERMEDIATE_CATCH_EVENT)
                  .setTenantId("t1")
                  .setState(ActivityInstanceState.ACTIVE)
                  .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));
      realRepo
          .signalEventRepository()
          .save(
              subId,
              new SignalSubscriptionRecord()
                  .setSignalSubscriptionId(subId)
                  .setSignalName("stormSig")
                  .setSignalType(SignalSubscriptionType.ACTIVITY)
                  .setInterrupting(true)
                  .setProcessDefinitionId(DEF_ID)
                  .setProcessDefinitionKey("proc-p3")
                  .setProcessInstanceId(piId)
                  .setActivityInstanceId(actId)
                  .setActivityDefinitionKey("c-" + i)
                  .setTenantId("t1"));
    }

    final SignalSubscriptionCorrelateProcessor proc =
        new SignalSubscriptionCorrelateProcessor(writer);
    final SignalDistributeCorrelateRecord cmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 9999L))
            .setSignalName("stormSig")
            .setTenantId("t1");
    // 批 1：处理 100 条，发出 1 条 O(1) 游标续批命令
    proc.processRecordNew(mockLogRecord(cmd.getDistributeSignalSubscriptionId(), -1L, cmd));
    assertEquals(100, completingActivities.size());
    assertEquals(1, continuations.size());
    final ContinuationCmd c1 = continuations.removeFirst();
    assertTrue(c1.batchOpRef() > 0);
    assertTrue(c1.payload().subscriptionRecord().size() <= 1);

    // 批 2：再处理 100 条，发出 1 条 O(1) 游标续批命令
    proc.processRecordDistribute(mockLogRecord(c1.key(), c1.opRef(), c1.batchOpRef(), c1.payload()));
    assertEquals(200, completingActivities.size());
    assertEquals(1, continuations.size());
    final ContinuationCmd c2 = continuations.removeFirst();
    assertTrue(c2.batchOpRef() > c1.batchOpRef());
    assertTrue(c2.payload().subscriptionRecord().size() <= 1);

    // 批 3：处理剩余 50 条，收口无后续命令
    proc.processRecordDistribute(mockLogRecord(c2.key(), c2.opRef(), c2.batchOpRef(), c2.payload()));
    assertEquals(total, completingActivities.size());
    assertEquals(0, continuations.size());
  }

  @Test
  void signalRemoteMultiChunkStaleFirstBatchDoesNotFalseFailAck() {
    final long piId = Protocol.encodeShardId(2, 300L);
    final long sourceCorrelateId = Protocol.encodeShardId(1, 610L); // M
    final long distId = Protocol.encodeShardId(1, 710L); // D
    seedProcessInstance(piId);

    // 前 100 条订阅指向已不存在的活动实例（陈旧订阅），后 20 条为活跃订阅
    for (int i = 0; i < 120; i++) {
      final long actId = Protocol.encodeShardId(2, 3000L + i);
      final long subId = Protocol.encodeShardId(2, 4000L + i);
      if (i >= 100) {
        realRepo
            .instanceRepository()
            .save(
                actId,
                new ActivityInstanceRecord()
                    .setActivityInstanceId(actId)
                    .setParentActivityInstanceId(piId)
                    .setProcessInstanceId(piId)
                    .setRootProcessInstanceId(piId)
                    .setProcessDefinitionId(DEF_ID)
                    .setProcessDefinitionKey("proc-p3")
                    .setActivityDefinitionKey("live-" + i)
                    .setActivityDefinitionType(BpmnElementType.INTERMEDIATE_CATCH_EVENT)
                    .setTenantId("t1")
                    .setState(ActivityInstanceState.ACTIVE)
                    .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));
      }
      realRepo
          .signalEventRepository()
          .save(
              subId,
              new SignalSubscriptionRecord()
                  .setSignalSubscriptionId(subId)
                  .setSignalName("staleFirstSig")
                  .setSignalType(SignalSubscriptionType.ACTIVITY)
                  .setInterrupting(true)
                  .setProcessDefinitionId(DEF_ID)
                  .setProcessDefinitionKey("proc-p3")
                  .setProcessInstanceId(piId)
                  .setActivityInstanceId(actId)
                  .setActivityDefinitionKey("s-" + i)
                  .setTenantId("t1"));
    }

    final SignalSubscriptionCorrelateProcessor proc =
        new SignalSubscriptionCorrelateProcessor(writer);
    final SignalDistributeCorrelateRecord distCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(sourceCorrelateId)
            .setSignalName("staleFirstSig")
            .setTenantId("t1");

    // 批 1 全是陈旧订阅 -> 不得提前回 Fail ACK，应排入游标续批命令
    proc.processRecordDistribute(mockLogRecord(sourceCorrelateId, distId, distCmd));
    verify(distBehavior, never()).distributeSerialFailAck(any(), any());
    verify(distBehavior, never()).distributeSerialOkAck(any(), any(), any());
    assertEquals(1, continuations.size());
    final ContinuationCmd c1 = continuations.removeFirst();
    assertEquals(distId, c1.opRef());
    assertTrue(c1.batchOpRef() > 0);
    assertEquals(1, c1.payload().subscriptionRecord().size());

    // 批 2 命中后 20 条活跃订阅 -> 统一回 OK ACK（原键 M + 20 条明细）
    proc.processRecordDistribute(mockLogRecord(c1.key(), c1.opRef(), c1.batchOpRef(), c1.payload()));
    assertEquals(20, completingActivities.size());
    verify(distBehavior, never()).distributeSerialFailAck(any(), any());
    final ArgumentCaptor<SignalDistributeCorrelateRecord> ackCaptor =
        ArgumentCaptor.forClass(SignalDistributeCorrelateRecord.class);
    verify(distBehavior, times(1)).distributeSerialOkAck(eq(proc), any(), ackCaptor.capture());
    assertEquals(
        sourceCorrelateId, ackCaptor.getValue().getDistributeSignalSubscriptionId());
    assertEquals(20, ackCaptor.getValue().subscriptionRecord().size());
  }

  @Test
  void authorizationHandlerGuardsMessageAndSignalWhenEnabled() {
    final DefaultListableBeanFactory bf = new DefaultListableBeanFactory();
    final BrokerCfg brokerCfg = new BrokerCfg();
    final AuthorizationCfg authCfg = new AuthorizationCfg();
    authCfg.setEnabled(true);
    authCfg.setAdminGroups(List.of("admins"));
    brokerCfg.setAuthorization(authCfg);
    bf.registerSingleton("brokerCfg", brokerCfg);
    when(writer.getBeanFactory()).thenReturn(bf);

    final AuthorizationHandler handler = new AuthorizationHandler(writer);

    // 缺失身份 -> 拒绝
    when(writer.currentAuthorizationMetadata()).thenReturn("");
    assertThrows(AuthorizationDeniedException.class, () -> handler.checkCorrelateMessage("m1"));
    assertThrows(AuthorizationDeniedException.class, () -> handler.checkBroadcastSignal("s1"));

    final MessageCorrelationRequestRecord msgReq =
        new MessageCorrelationRequestRecord().setMessageName("m1").setCorrelationKey("k1");
    new MessageCorrelationApiProcessor(writer).processRecord(mockLogRecord(1L, -1L, msgReq));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());

    final SignalCorrelationRequestRecord sigReq =
        new SignalCorrelationRequestRecord().setSignalName("s1");
    new SignalCorrelationApiProcessor(writer).processRecord(mockLogRecord(2L, -1L, sigReq));
    verify(writer, times(2))
        .adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());

    // 已认证普通用户 -> 放行
    when(writer.currentAuthorizationMetadata()).thenReturn("{\"userId\":\"u1\",\"groups\":[]}");
    handler.checkCorrelateMessage("m1");
    handler.checkBroadcastSignal("s1");
  }

  @Test
  void raftWireRoundTripReplaysMessageAndSignalSubscriptionAppliersCleanly() {
    final var msgCreated = new RocksdbRepositoryMessageSubscriptionCreatedApplierImpl(realRepo);
    final var sigCreated = new RocksdbRepositorySignalCreatedApplierImpl(realRepo);

    final long mId = Protocol.encodeShardId(2, 401L);
    final MessageSubscriptionRecord origMsg =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(mId)
            .setMessageName("wireMsg")
            .setCorrelationKey("wk")
            .setMessageType(MessageSubscriptionType.EVENT_SUB_PROCESS)
            .setInterrupting(false)
            .setProcessDefinitionId(DEF_ID)
            .setProcessDefinitionKey("proc-p3")
            .setProcessInstanceId(100L)
            .setActivityInstanceId(100L)
            .setActivityDefinitionKey("ms1")
            .setTenantId("t1");
    final UnsafeBuffer mBuf = new UnsafeBuffer(new byte[origMsg.getLength()]);
    origMsg.write(mBuf, 0);
    final MessageSubscriptionRecord decodedMsg = new MessageSubscriptionRecord();
    decodedMsg.wrap(mBuf, 0, origMsg.getLength());
    assertEquals(
        MessageSubscriptionLifeCycle.CREATED,
        MessageSubscriptionLifeCycle.from(MessageSubscriptionLifeCycle.CREATED.value()));
    msgCreated.applyState(mId, decodedMsg);
    assertTrue(realRepo.messageEventRepository().query(mId).isPresent());
    assertEquals(
        MessageSubscriptionType.EVENT_SUB_PROCESS,
        realRepo.messageEventRepository().query(mId).get().getMessageType());

    final long sId = Protocol.encodeShardId(2, 402L);
    final SignalSubscriptionRecord origSig =
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(sId)
            .setSignalName("wireSig")
            .setSignalType(SignalSubscriptionType.EVENT_SUB_PROCESS)
            .setInterrupting(true)
            .setProcessDefinitionId(DEF_ID)
            .setProcessDefinitionKey("proc-p3")
            .setProcessInstanceId(100L)
            .setActivityInstanceId(100L)
            .setActivityDefinitionKey("ss1")
            .setTenantId("t1");
    final UnsafeBuffer sBuf = new UnsafeBuffer(new byte[origSig.getLength()]);
    origSig.write(sBuf, 0);
    final SignalSubscriptionRecord decodedSig = new SignalSubscriptionRecord();
    decodedSig.wrap(sBuf, 0, origSig.getLength());
    assertEquals(
        SignalSubscriptionLifeCycle.CREATED,
        SignalSubscriptionLifeCycle.from(SignalSubscriptionLifeCycle.CREATED.value()));
    sigCreated.applyState(sId, decodedSig);
    assertTrue(realRepo.signalEventRepository().query(sId).isPresent());
    assertEquals(
        SignalSubscriptionType.EVENT_SUB_PROCESS,
        realRepo.signalEventRepository().query(sId).get().getSignalType());
  }

  private void seedProcessInstance(final long piId) {
    realRepo
        .processInstanceRepository()
        .save(
            piId,
            new ProcessInstanceRecord()
                .setProcessInstanceId(piId)
                .setRootProcessInstanceId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("proc-p3")
                .setTenantId("t1")
                .setState(ProcessInstanceState.ACTIVATED)
                .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATED));
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> mockLogRecord(
      final long key, final long opRef, final T value) {
    return mockLogRecord(key, opRef, -1L, value);
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> mockLogRecord(
      final long key, final long opRef, final long batchOpRef, final T value) {
    final BusinessLogRecord<T> logRecord = mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(key);
    when(logRecord.getOperationReferenceKey()).thenReturn(opRef);
    when(logRecord.getBatchOperationReferenceKey()).thenReturn(batchOpRef);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(value);
    return logRecord;
  }
}
