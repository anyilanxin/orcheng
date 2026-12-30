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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.message.processor.MessageCorrelationApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.signal.processor.SignalCorrelationApiProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.EngineReservedVariables;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.async.AsyncRequestLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.message.CommandApiMessageValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.signal.CommandApiSignalValueLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.async.ImmutableAsyncRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.ImmutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.ImmutableSignalEventRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Phase 0 引擎处理器与行为回归测试。 */
class MessageAndSignalPhase0ProcessorTest {
  private static final long REQ_ID = 800L;

  private LogEventWriter writer;
  private ImmutableBusinessRepository repository;
  private ImmutableMessageEventRepository messageRepo;
  private ImmutableSignalEventRepository signalRepo;
  private ImmutableActivityInstanceRepository activityRepo;
  private ImmutableProcessInstanceRepository processRepo;
  private ImmutableAsyncRepository asyncRepo;
  private ImmutableBpmnResourceRepository bpmnRepo;
  private VariableBehavior variableBehavior;
  private DistributeSerialBehavior distributeSerialBehavior;
  private AtomicLong idSeq;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class);
    repository = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    messageRepo = mock(ImmutableMessageEventRepository.class);
    signalRepo = mock(ImmutableSignalEventRepository.class);
    activityRepo = mock(ImmutableActivityInstanceRepository.class);
    processRepo = mock(ImmutableProcessInstanceRepository.class);
    asyncRepo = mock(ImmutableAsyncRepository.class);
    bpmnRepo = mock(ImmutableBpmnResourceRepository.class);
    variableBehavior = mock(VariableBehavior.class);
    distributeSerialBehavior = mock(DistributeSerialBehavior.class);
    final Behavior behavior = mock(Behavior.class);
    idSeq = new AtomicLong(1000L);

    when(writer.getRepository()).thenReturn(repository);
    when(writer.behavior()).thenReturn(behavior);
    final TimerDueDateChecker timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.timerChecker()).thenReturn(timerChecker);
    final com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior
        processDefBehavior =
            mock(
                com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior
                    .class);
    when(processDefBehavior.isStartEventDefinitionActive(anyLong(), any(), any())).thenReturn(true);
    when(behavior.processDefinitionBehavior()).thenReturn(processDefBehavior);
    when(writer.nextShardKey()).thenAnswer(_ -> idSeq.incrementAndGet());
    when(writer.nextShardKey(anyLong())).thenAnswer(_ -> idSeq.incrementAndGet());
    when(repository.messageEventRepository()).thenReturn(messageRepo);
    when(repository.signalEventRepository()).thenReturn(signalRepo);
    when(repository.instanceRepository()).thenReturn(activityRepo);
    when(repository.processInstanceRepository()).thenReturn(processRepo);
    when(repository.asyncRepository()).thenReturn(asyncRepo);
    when(repository.bpmnResourceRepository()).thenReturn(bpmnRepo);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.distributeSerialBehavior()).thenReturn(distributeSerialBehavior);
  }

  @Test
  void signalApiProcessorUsesRightValueTypeAndReturnsAsyncReceipt() {
    final SignalCorrelationApiProcessor processor = new SignalCorrelationApiProcessor(writer);
    assertEquals(ValueType.SIGNAL_SUBSCRIPTION_API, processor.valueType());

    final SignalCorrelationRequestRecord req =
        new SignalCorrelationRequestRecord()
            .setSignalName("sig-go")
            .setProcessInstanceId(77L)
            .setTenantId("tenant-1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalCorrelationRequestRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(req);

    processor.processRecord(logRecord);

    final ArgumentCaptor<SignalDistributeCorrelateRecord> cmdCaptor =
        ArgumentCaptor.forClass(SignalDistributeCorrelateRecord.class);
    verify(writer)
        .addCommand(
            anyLong(),
            eq(SignalDistributeCorrelateLifeCycle.CREATE),
            eq(REQ_ID),
            cmdCaptor.capture());
    assertEquals(77L, cmdCaptor.getValue().getProcessInstanceId());

    final ArgumentCaptor<SignalCorrelationResponseRecord> respCaptor =
        ArgumentCaptor.forClass(SignalCorrelationResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiSignalValueLifeCycle.CORRELATION_RESPONSE),
            eq(REQ_ID),
            respCaptor.capture());
    assertEquals(
        cmdCaptor.getValue().getDistributeSignalSubscriptionId(),
        respCaptor.getValue().getSignalBroadcastId());
    assertEquals("sig-go", respCaptor.getValue().getSignalName());
    assertEquals(77L, respCaptor.getValue().getProcessInstanceId());
    assertEquals("tenant-1", respCaptor.getValue().getTenantId());
  }

  @Test
  void messageApiProcessorAcceptsAsyncWithoutAsyncRequestRecord() {
    final MessageCorrelationApiProcessor processor = new MessageCorrelationApiProcessor(writer);
    final MessageCorrelationRequestRecord req =
        new MessageCorrelationRequestRecord()
            .setMessageName("msg-go")
            .setCorrelationKey("k1")
            .setProcessInstanceId(88L)
            .setTenantId("tenant-1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageCorrelationRequestRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(req);

    processor.processRecord(logRecord);

    final ArgumentCaptor<MessageDistributeCorrelateRecord> cmdCaptor =
        ArgumentCaptor.forClass(MessageDistributeCorrelateRecord.class);
    verify(writer)
        .addCommand(
            anyLong(),
            eq(MessageDistributeCorrelateLifeCycle.CREATE),
            eq(REQ_ID),
            cmdCaptor.capture());
    assertEquals(88L, cmdCaptor.getValue().getProcessInstanceId());
    verify(writer, never()).addEvent(anyLong(), eq(AsyncRequestLifeCycle.CREATED), anyLong(), any());

    final ArgumentCaptor<MessageCorrelationResponseRecord> respCaptor =
        ArgumentCaptor.forClass(MessageCorrelationResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiMessageValueLifeCycle.CORRELATION_RESPONSE),
            eq(REQ_ID),
            respCaptor.capture());
    assertEquals(
        cmdCaptor.getValue().getDistributeMessageSubscriptionId(),
        respCaptor.getValue().getMessageCorrelationId());
    assertEquals("msg-go", respCaptor.getValue().getMessageName());
    assertEquals("k1", respCaptor.getValue().getCorrelationKey());
    assertEquals(88L, respCaptor.getValue().getProcessInstanceId());
    assertEquals("tenant-1", respCaptor.getValue().getTenantId());
  }

  @Test
  void messageAndSignalApiProcessorsRejectInvalidInputsSynchronously() {
    final MessageCorrelationApiProcessor msgProcessor = new MessageCorrelationApiProcessor(writer);
    final String reservedKey = EngineReservedVariables.PREFIX + "mi_cursor";

    // 1) Message 空名称拒绝
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageCorrelationRequestRecord> blankMsg = mock(BusinessLogRecord.class);
    when(blankMsg.getRequestId()).thenReturn(1L);
    when(blankMsg.getValue()).thenReturn(new MessageCorrelationRequestRecord().setMessageName(" "));
    msgProcessor.processRecord(blankMsg);
    verify(writer).adErrorResponse(eq(1L), eq(-1), contains("消息名称不能为空"));

    // 2) Message 保留前缀变量拒绝
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageCorrelationRequestRecord> reservedMsg = mock(BusinessLogRecord.class);
    when(reservedMsg.getRequestId()).thenReturn(2L);
    when(reservedMsg.getValue())
        .thenReturn(
            new MessageCorrelationRequestRecord()
                .setMessageName("m1")
                .setCorrelationKey("k1")
                .setVariables(Map.of(reservedKey, "x")));
    msgProcessor.processRecord(reservedMsg);
    verify(writer).adErrorResponse(eq(2L), eq(-1), contains("保留前缀"));

    // 3) Message 启动消息携带 processInstanceId 拒绝
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageCorrelationRequestRecord> startWithPid = mock(BusinessLogRecord.class);
    when(startWithPid.getRequestId()).thenReturn(3L);
    when(startWithPid.getValue())
        .thenReturn(
            new MessageCorrelationRequestRecord()
                .setMessageName("m1")
                .setCorrelationKey("")
                .setProcessInstanceId(10L));
    msgProcessor.processRecord(startWithPid);
    verify(writer).adErrorResponse(eq(3L), eq(-1), contains("processInstanceId"));

    // 4) Signal 空名称 & 保留前缀变量拒绝
    final SignalCorrelationApiProcessor sigProcessor = new SignalCorrelationApiProcessor(writer);
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalCorrelationRequestRecord> blankSig = mock(BusinessLogRecord.class);
    when(blankSig.getRequestId()).thenReturn(4L);
    when(blankSig.getValue()).thenReturn(new SignalCorrelationRequestRecord().setSignalName(""));
    sigProcessor.processRecord(blankSig);
    verify(writer).adErrorResponse(eq(4L), eq(-1), contains("信号名称不能为空"));

    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalCorrelationRequestRecord> reservedSig = mock(BusinessLogRecord.class);
    when(reservedSig.getRequestId()).thenReturn(5L);
    when(reservedSig.getValue())
        .thenReturn(
            new SignalCorrelationRequestRecord()
                .setSignalName("s1")
                .setVariables(Map.of(reservedKey, "x")));
    sigProcessor.processRecord(reservedSig);
    verify(writer).adErrorResponse(eq(5L), eq(-1), contains("保留前缀"));

    verify(writer, never()).addCommand(anyLong(), any(), anyLong(), any());
  }

  @Test
  void catchEventBehaviorSetsInterruptingTrueForIntermediateMessageAndSignal() {
    final CatchEventBehavior catchEventBehavior =
        new CatchEventBehavior(
            writer, variableBehavior, mock(TimerDueDateChecker.class), mock(JobBehavior.class));
    final ActivityContent ctx = mock(ActivityContent.class);
    when(ctx.getProcessInstanceId()).thenReturn(10L);
    when(ctx.getProcessDefinitionId()).thenReturn(20L);
    when(ctx.getActivityInstanceId()).thenReturn(30L);
    when(ctx.getActivityDefinitionKey()).thenReturn("catch1");
    when(ctx.getRequestId()).thenReturn(REQ_ID);
    when(ctx.getTenantIdBuffer()).thenReturn(wrapArray("t1".getBytes()));
    when(ctx.getProcessDefinitionKeyBuffer()).thenReturn(wrapArray("p1".getBytes()));

    final BpmnCatchEventElement msgElement = new BpmnCatchEventElement("catch1");
    final BpmnMessage msg = new BpmnMessage("m");
    msg.setMessageName("order-msg");
    final ScriptExpression corrExpr = mock(ScriptExpression.class);
    when(corrExpr.evaluateString(any())).thenReturn(Either.right("k-1"));
    msg.setCorrelationKeyExpression(corrExpr);
    msgElement.setMessage(msg);

    assertTrue(catchEventBehavior.subscribeCatchEvent(msgElement, ctx).isRight());
    final ArgumentCaptor<MessageSubscriptionRecord> msgCaptor =
        ArgumentCaptor.forClass(MessageSubscriptionRecord.class);
    verify(writer)
        .addEvent(
            anyLong(), eq(MessageSubscriptionLifeCycle.CREATED), eq(REQ_ID), msgCaptor.capture());
    assertTrue(msgCaptor.getValue().isInterrupting());

    final BpmnCatchEventElement sigElement = new BpmnCatchEventElement("catch2");
    final BpmnSignal sig = new BpmnSignal("s");
    sig.setSignalName("order-sig");
    sigElement.setSignal(sig);

    assertTrue(catchEventBehavior.subscribeCatchEvent(sigElement, ctx).isRight());
    final ArgumentCaptor<SignalSubscriptionRecord> sigCaptor =
        ArgumentCaptor.forClass(SignalSubscriptionRecord.class);
    verify(writer)
        .addEvent(
            anyLong(), eq(SignalSubscriptionLifeCycle.CREATED), eq(REQ_ID), sigCaptor.capture());
    assertTrue(sigCaptor.getValue().isInterrupting());
  }

  @Test
  void emptyCorrelationKeyTriggersAllMatchingStartMessageDefinitions() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    final MessageSubscriptionRecord startA =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(1L)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setMessageName("order-created")
            .setProcessDefinitionId(101L)
            .setProcessDefinitionKey("proc-a")
            .setActivityDefinitionKey("s-a")
            .setTenantId("t1");
    final MessageSubscriptionRecord startB =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(2L)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setMessageName("order-created")
            .setProcessDefinitionId(102L)
            .setProcessDefinitionKey("proc-b")
            .setActivityDefinitionKey("s-b")
            .setTenantId("t1");
    doAnswer(
            inv -> {
              final ImmutableMessageEventRepository.MessageVisitor visitor = inv.getArgument(2);
              visitor.visit(startA);
              visitor.visit(startB);
              return null;
            })
        .when(messageRepo)
        .visitorStartMessage(eq("order-created"), eq("t1"), any());

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(500L)
            .setMessageName("order-created")
            .setCorrelationKey("")
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(500L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(writer, times(2))
        .addCommand(
            anyLong(),
            eq(ProcessInstanceLifeCycle.ACTIVATING),
            eq(REQ_ID),
            any(ProcessInstanceRecord.class));
    verify(writer)
        .addEvent(
            eq(500L), eq(MessageDistributeCorrelateLifeCycle.CORRELATED), eq(REQ_ID), eq(cmd));
    assertEquals(1L, cmd.getSubscriptionRecord().getMessageSubscriptionId());
    verify(writer, never()).adResponse(any(), anyLong(), any());
  }

  @Test
  void unmatchedNonEmptyCorrelationKeyDoesNotFallBackToStartMessage() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    final MessageDistributeCorrelateRecord stored =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(600L)
            .setMessageName("order-paid")
            .setCorrelationKey("order-999")
            .setTenantId("t1")
            .setLifeCycle(MessageDistributeCorrelateLifeCycle.CREATED);
    when(messageRepo.queryCorrelate(600L)).thenReturn(Optional.of(stored));

    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(600L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(stored);

    processor.processRecordDistributeCompleteConfirm(logRecord);

    verify(messageRepo, never()).correlationStartMessage(any(), any());
    verify(messageRepo, never()).visitorStartMessage(any(), any(), any());
    verify(writer)
        .addEvent(
            eq(600L), eq(MessageDistributeCorrelateLifeCycle.FAILED), eq(REQ_ID), eq(stored));
    verify(writer, never()).adErrorResponse(anyLong(), anyInt(), any());
  }

  @Test
  void messageLocalTargetedInstanceMissingSubscriptionFailsWithoutDistributeSerial() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    when(processRepo.getRecord(888L)).thenReturn(new ProcessInstanceRecord().setProcessInstanceId(888L));
    when(messageRepo.correlationMessage("msg-x", "k-x", "t1", 888L)).thenReturn(null);

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(705L)
            .setMessageName("msg-x")
            .setCorrelationKey("k-x")
            .setProcessInstanceId(888L)
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(705L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(distributeSerialBehavior, never())
        .addDistributeSerial(any(), anyLong(), any(Boolean.class), any(Boolean.class), anyLong(), any());
    verify(writer)
        .addEvent(eq(705L), eq(MessageDistributeCorrelateLifeCycle.FAILED), eq(REQ_ID), eq(cmd));
  }

  @Test
  void signalLocalTargetedInstanceShortCircuitsWithoutDistributeSerial() {
    final SignalSubscriptionCorrelateProcessor processor =
        new SignalSubscriptionCorrelateProcessor(writer);

    when(processRepo.getRecord(999L)).thenReturn(new ProcessInstanceRecord().setProcessInstanceId(999L));

    final SignalDistributeCorrelateRecord cmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(905L)
            .setSignalName("sig-miss")
            .setProcessInstanceId(999L)
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(905L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(signalRepo, never()).visitorStartSignal(any(), any(), any());
    verify(distributeSerialBehavior, never())
        .addDistributeSerial(any(), anyLong(), any(Boolean.class), any(Boolean.class), anyLong(), any());
    verify(writer)
        .addEvent(eq(905L), eq(SignalDistributeCorrelateLifeCycle.FAILED), eq(REQ_ID), eq(cmd));
  }

  @Test
  void messageBoundaryEventWritesVariablesToNewBoundaryScopeNotHost() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    final ActivityInstanceRecord host =
        new ActivityInstanceRecord()
            .setActivityInstanceId(200L)
            .setProcessInstanceId(100L)
            .setRootProcessInstanceId(100L)
            .setParentActivityInstanceId(100L)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("proc-1")
            .setTenantId("t1")
            .setActivityDefinitionKey("task-host")
            .setState(ActivityInstanceState.ACTIVE)
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    when(activityRepo.getRecord(200L)).thenReturn(host);
    when(processRepo.getSequenceCounter(100L)).thenReturn(3);

    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    final BpmnProcess process = mock(BpmnProcess.class);
    final BpmnCatchEventElement boundary = new BpmnCatchEventElement("b-msg");
    boundary.setName("msgBoundary");
    boundary.setElementType(BpmnElementType.BOUNDARY_EVENT);
    when(bpmnRepo.getRuntime(10L)).thenReturn(runtime);
    when(runtime.executableProcess()).thenReturn(process);
    when(process.getElementById("b-msg", BpmnCatchEventElement.class)).thenReturn(boundary);

    final DirectBuffer vars = wrapArray(convertToMsgPack(Map.of("amount", 100)));
    final MessageSubscriptionRecord sub =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(300L)
            .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
            .setMessageName("cancel-msg")
            .setCorrelationKey("c-1")
            .setProcessDefinitionId(10L)
            .setProcessInstanceId(100L)
            .setActivityInstanceId(200L)
            .setActivityDefinitionKey("b-msg")
            .setInterrupting(true)
            .setTenantId("t1");
    when(messageRepo.correlationMessage("cancel-msg", "c-1", "t1", -1L))
        .thenReturn(sub, (MessageSubscriptionRecord) null);

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(700L)
            .setMessageName("cancel-msg")
            .setCorrelationKey("c-1")
            .setTenantId("t1")
            .setVariables(vars);
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(700L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    final ArgumentCaptor<ActivityInstanceRecord> targetCaptor =
        ArgumentCaptor.forClass(ActivityInstanceRecord.class);
    verify(variableBehavior).variableUpdate(eq(REQ_ID), targetCaptor.capture(), any());
    assertNotEquals(200L, targetCaptor.getValue().getActivityInstanceId());
    assertEquals("b-msg", targetCaptor.getValue().getActivityDefinitionKey());
    verify(variableBehavior, never())
        .variableCreate(anyLong(), any(ActivityInstanceRecord.class), any());
  }

  @Test
  void messageOnTerminalHostCancelsSubscriptionWithoutNpeOrActivation() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    when(activityRepo.getRecord(200L)).thenReturn(null);
    final MessageSubscriptionRecord sub =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(300L)
            .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
            .setMessageName("late-msg")
            .setCorrelationKey("c-1")
            .setProcessDefinitionId(10L)
            .setProcessInstanceId(100L)
            .setActivityInstanceId(200L)
            .setActivityDefinitionKey("b-msg")
            .setTenantId("t1");
    when(messageRepo.correlationMessage("late-msg", "c-1", "t1", -1L))
        .thenReturn(sub, (MessageSubscriptionRecord) null);

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(701L)
            .setMessageName("late-msg")
            .setCorrelationKey("c-1")
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(701L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(writer).addEvent(eq(300L), eq(MessageSubscriptionLifeCycle.CANCELED), eq(REQ_ID), any());
    verify(writer, never())
        .addCommand(anyLong(), eq(ActivityInstanceLifeCycle.ACTIVATING), anyLong(), any());
    verify(distributeSerialBehavior)
        .addDistributeSerial(
            eq(processor), eq(701L), eq(true), eq(true), eq(REQ_ID), eq(cmd));
  }

  @Test
  void messageLocalStaleSubscriptionCancelledThenContinuesToLiveSubscription() {
    final MessageSubscriptionCorrelateProcessor processor =
        new MessageSubscriptionCorrelateProcessor(writer);

    final ActivityInstanceRecord liveAct =
        new ActivityInstanceRecord()
            .setActivityInstanceId(210L)
            .setProcessInstanceId(110L)
            .setRootProcessInstanceId(110L)
            .setParentActivityInstanceId(110L)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("proc-1")
            .setTenantId("t1")
            .setActivityDefinitionKey("catch-live")
            .setState(ActivityInstanceState.ACTIVE)
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    when(activityRepo.getRecord(200L)).thenReturn(null);
    when(activityRepo.getRecord(210L)).thenReturn(liveAct);

    final MessageSubscriptionRecord staleSub =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(300L)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setMessageName("dup-msg")
            .setCorrelationKey("c-2")
            .setProcessDefinitionId(10L)
            .setProcessInstanceId(100L)
            .setActivityInstanceId(200L)
            .setActivityDefinitionKey("catch-stale")
            .setTenantId("t1");
    final MessageSubscriptionRecord liveSub =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(301L)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setMessageName("dup-msg")
            .setCorrelationKey("c-2")
            .setProcessDefinitionId(10L)
            .setProcessInstanceId(110L)
            .setActivityInstanceId(210L)
            .setActivityDefinitionKey("catch-live")
            .setTenantId("t1");
    when(messageRepo.correlationMessage("dup-msg", "c-2", "t1", -1L))
        .thenReturn(staleSub, liveSub);

    final MessageDistributeCorrelateRecord cmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(702L)
            .setMessageName("dup-msg")
            .setCorrelationKey("c-2")
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<MessageDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(702L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(writer).addEvent(eq(300L), eq(MessageSubscriptionLifeCycle.CANCELED), eq(REQ_ID), any());
    verify(writer).addEvent(eq(301L), eq(MessageSubscriptionLifeCycle.CORRELATED), eq(REQ_ID), any());
    verify(writer)
        .addCommand(eq(210L), eq(ActivityInstanceLifeCycle.COMPLETING), eq(REQ_ID), eq(liveAct));
    verify(writer)
        .addEvent(
            eq(702L), eq(MessageDistributeCorrelateLifeCycle.CORRELATED), eq(REQ_ID), eq(cmd));
  }

  @Test
  void signalFiltersByProcessInstanceIdAndWritesBoundaryVariablesToOwnScope() {
    final SignalSubscriptionCorrelateProcessor processor =
        new SignalSubscriptionCorrelateProcessor(writer);

    final ActivityInstanceRecord host =
        new ActivityInstanceRecord()
            .setActivityInstanceId(500L)
            .setProcessInstanceId(102L)
            .setRootProcessInstanceId(102L)
            .setParentActivityInstanceId(102L)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("proc-1")
            .setTenantId("t1")
            .setActivityDefinitionKey("task-host")
            .setState(ActivityInstanceState.ACTIVE)
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    when(activityRepo.getRecord(500L)).thenReturn(host);
    when(processRepo.getSequenceCounter(102L)).thenReturn(1);

    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    final BpmnProcess process = mock(BpmnProcess.class);
    final BpmnCatchEventElement boundary = new BpmnCatchEventElement("b-sig");
    boundary.setName("sigBoundary");
    boundary.setElementType(BpmnElementType.BOUNDARY_EVENT);
    when(bpmnRepo.getRuntime(10L)).thenReturn(runtime);
    when(runtime.executableProcess()).thenReturn(process);
    when(process.getElementById("b-sig", BpmnCatchEventElement.class)).thenReturn(boundary);

    final SignalSubscriptionRecord wrongInstance =
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(11L)
            .setSignalType(SignalSubscriptionType.ACTIVITY)
            .setSignalName("go")
            .setProcessInstanceId(101L)
            .setActivityInstanceId(499L)
            .setTenantId("t1");
    final SignalSubscriptionRecord rightInstance =
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(12L)
            .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
            .setInterrupting(true)
            .setSignalName("go")
            .setProcessDefinitionId(10L)
            .setProcessInstanceId(102L)
            .setActivityInstanceId(500L)
            .setActivityDefinitionKey("b-sig")
            .setTenantId("t1");
    doAnswer(
            inv -> {
              final ImmutableSignalEventRepository.SignalVisitor visitor = inv.getArgument(3);
              visitor.visit(wrongInstance);
              visitor.visit(rightInstance);
              return null;
            })
        .when(signalRepo)
        .visitorSignalAfter(eq("go"), eq("t1"), eq(0L), any());

    final DirectBuffer vars = wrapArray(convertToMsgPack(Map.of("flag", true)));
    final SignalDistributeCorrelateRecord cmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(900L)
            .setSignalName("go")
            .setProcessInstanceId(102L)
            .setTenantId("t1")
            .setVariables(vars);
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(900L);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    verify(signalRepo, never()).visitorStartSignal(any(), any(), any());
    verify(writer, never())
        .addEvent(eq(11L), eq(SignalSubscriptionLifeCycle.CORRELATED), anyLong(), any());
    final ArgumentCaptor<SignalSubscriptionRecord> correlatedCaptor =
        ArgumentCaptor.forClass(SignalSubscriptionRecord.class);
    verify(writer)
        .addEvent(
            eq(12L),
            eq(SignalSubscriptionLifeCycle.CORRELATED),
            eq(REQ_ID),
            correlatedCaptor.capture());
    assertEquals(12L, correlatedCaptor.getValue().getSignalSubscriptionId());
    assertEquals(102L, correlatedCaptor.getValue().getProcessInstanceId());

    final ArgumentCaptor<ActivityInstanceRecord> targetCaptor =
        ArgumentCaptor.forClass(ActivityInstanceRecord.class);
    verify(variableBehavior).variableUpdate(eq(REQ_ID), targetCaptor.capture(), any());
    assertNotEquals(500L, targetCaptor.getValue().getActivityInstanceId());
    assertEquals("b-sig", targetCaptor.getValue().getActivityDefinitionKey());
    verify(variableBehavior, never())
        .variableCreate(anyLong(), any(ActivityInstanceRecord.class), any());
  }
}
