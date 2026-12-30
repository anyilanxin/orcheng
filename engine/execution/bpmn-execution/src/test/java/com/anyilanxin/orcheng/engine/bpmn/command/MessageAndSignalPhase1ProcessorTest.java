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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEventBasedGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnReceiveTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSendTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.EndEventElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.IntermediateCatchEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.gateway.EventBasedGatewayElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task.ReceiveTaskProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task.SendTaskElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.structpack.util.DocumentUtil;
import com.anyilanxin.orcheng.utils.Either;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Phase 1 处理器与行为单元测试：ReceiveTask / SendTask / EndEvent / Throw payload / EventBasedGateway。 */
class MessageAndSignalPhase1ProcessorTest {
  private static final long REQ_ID = 900L;

  private LogEventWriter writer;
  private Behavior behavior;
  private ImmutableBusinessRepository repository;
  private ImmutableActivityInstanceRepository activityRepo;
  private ActivityInstanceBehavior activityInstanceBehavior;
  private InputOutputBehavior inputOutputBehavior;
  private SequenceFlowBehavior sequenceFlowBehavior;
  private VariableBehavior variableBehavior;
  private JobBehavior jobBehavior;
  private IncidentBehavior incidentBehavior;
  private BatchBehavior batchBehavior;
  private CatchEventBehavior catchEventBehavior;
  private AtomicLong idSeq;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class);
    behavior = mock(Behavior.class);
    repository = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    activityRepo = mock(ImmutableActivityInstanceRepository.class);
    activityInstanceBehavior = mock(ActivityInstanceBehavior.class);
    inputOutputBehavior = mock(InputOutputBehavior.class);
    sequenceFlowBehavior = mock(SequenceFlowBehavior.class);
    variableBehavior = mock(VariableBehavior.class);
    jobBehavior = mock(JobBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);
    batchBehavior = mock(BatchBehavior.class);
    catchEventBehavior = mock(CatchEventBehavior.class);
    idSeq = new AtomicLong(2000L);

    when(writer.getRepository()).thenReturn(repository);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.millis()).thenReturn(123456L);
    when(writer.nextShardKey(anyLong())).thenAnswer(_ -> idSeq.incrementAndGet());
    when(repository.instanceRepository()).thenReturn(activityRepo);
    when(behavior.activityInstanceBehavior()).thenReturn(activityInstanceBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(inputOutputBehavior);
    when(behavior.sequenceFlowBehavior()).thenReturn(sequenceFlowBehavior);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.jobBehavior()).thenReturn(jobBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.batchBehavior()).thenReturn(batchBehavior);
    when(behavior.catchEvent()).thenReturn(catchEventBehavior);
    when(behavior.throwEventDispatcher())
        .thenAnswer(
            _ ->
                new com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent
                    .ThrowEventDispatcher(
                    List.of(
                        new com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent
                            .MessageThrowEventHandler(behavior.catchEvent(), jobBehavior),
                        new com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent
                            .SignalThrowEventHandler(behavior.catchEvent()),
                        new com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent
                            .MultipleThrowEventHandler(behavior.catchEvent()))));
    when(inputOutputBehavior.createActivityInput(any(), any())).thenReturn(Either.right(true));
    when(inputOutputBehavior.createActivityOutput(any(), any())).thenReturn(Either.right(true));
  }

  @Test
  void receiveTaskProcessorCoversFullLifecycleAndFeedbackParent() {
    final BpmnReceiveTask task = new BpmnReceiveTask("recv-1");
    final BpmnMessage message = new BpmnMessage("msg-1");
    message.setMessageName("orderMsg");
    message.setCorrelationKeyExpression(mockExpr("k1"));
    task.setMessage(message);
    final BpmnBoundaryEvent boundary = new BpmnBoundaryEvent("b1");
    task.attach(boundary);

    final ActivityContent ctx = new ActivityContent(baseRecord("recv-1", BpmnElementType.RECEIVE_TASK), REQ_ID);
    final ReceiveTaskProcessor processor = new ReceiveTaskProcessor(writer);

    when(catchEventBehavior.subscribeBoundaryEvent(any(), eq(ctx))).thenReturn(Either.right(true));
    when(catchEventBehavior.subscribeMessageEvent(eq(message), eq(ctx))).thenReturn(Either.right(true));

    processor.onActivating(task, ctx);
    verify(inputOutputBehavior).createActivityInput(task, ctx);
    verify(activityInstanceBehavior).onActivating(task, ctx);

    processor.onActivated(task, ctx);
    verify(catchEventBehavior).subscribeBoundaryEvent(task.getBoundaryEvents(), ctx);
    verify(catchEventBehavior).subscribeMessageEvent(message, ctx);
    verify(activityInstanceBehavior).onActivated(task, ctx);

    processor.onCompleting(task, ctx);
    verify(catchEventBehavior).unsubscribeEvent(ctx);
    verify(activityInstanceBehavior).onCompleting(task, ctx);

    processor.onCompleted(task, ctx);
    verify(inputOutputBehavior).createActivityOutput(task, ctx);
    verify(sequenceFlowBehavior).onTaking(eq(task), eq(ctx), any());
    verify(variableBehavior).variableHistory(ctx);

    // feedback parent 分支
    final ActivityInstanceRecord parent = baseRecord("parent-1", BpmnElementType.SUB_PROCESS);
    parent.setActivityInstanceId(999L);
    when(activityRepo.getRecord(999L)).thenReturn(parent);
    final ActivityInstanceRecord fbRec = baseRecord("recv-1", BpmnElementType.RECEIVE_TASK);
    fbRec.setFeedBackParentActivityInstanceId(999L);
    final ActivityContent fbCtx = new ActivityContent(fbRec, REQ_ID);
    processor.onCompleted(task, fbCtx);
    verify(writer)
        .addCommand(eq(999L), eq(ActivityInstanceLifeCycle.COMPLETING), eq(REQ_ID), eq(parent));

    processor.onTerminating(task, ctx);
    verify(activityInstanceBehavior).onTerminating(ctx);
    verify(activityInstanceBehavior).toTerminated(ctx);

    processor.onTerminated(task, ctx);
    verify(activityInstanceBehavior).onTerminated(ctx);
  }

  @Test
  void receiveTaskProcessorRollsBackBoundaryWhenMessageSubscriptionFails() {
    final BpmnReceiveTask task = new BpmnReceiveTask("recv-err");
    final BpmnMessage message = new BpmnMessage("msg-err");
    message.setMessageName("badMsg");
    message.setCorrelationKeyExpression(mockExpr("bad"));
    task.setMessage(message);
    final ActivityContent ctx =
        new ActivityContent(baseRecord("recv-err", BpmnElementType.RECEIVE_TASK), REQ_ID);

    when(catchEventBehavior.subscribeBoundaryEvent(any(), eq(ctx))).thenReturn(Either.right(true));
    when(catchEventBehavior.subscribeMessageEvent(eq(message), eq(ctx)))
        .thenReturn(Either.left("expr failed"));

    final ReceiveTaskProcessor processor = new ReceiveTaskProcessor(writer);
    processor.onActivated(task, ctx);

    verify(catchEventBehavior).unsubscribeEvent(ctx);
    verify(incidentBehavior)
        .createActivityIncident(ctx, ActivityInstanceLifeCycle.ACTIVATED, "expr failed");
    verify(activityInstanceBehavior, never()).onActivated(task, ctx);
  }

  @Test
  void sendTaskJobModeCreatesJobAndStaysActive() {
    final BpmnSendTask sendTask = new BpmnSendTask("send-job");
    final BpmnJobProperties jobProps = new BpmnJobProperties();
    sendTask.setJobProperties(jobProps);
    final ActivityContent ctx =
        new ActivityContent(baseRecord("send-job", BpmnElementType.SEND_TASK), REQ_ID);

    when(catchEventBehavior.subscribeBoundaryEvent(any(), eq(ctx))).thenReturn(Either.right(true));
    when(jobBehavior.createActivityJob(jobProps, ctx)).thenReturn(Either.right(true));

    final SendTaskElementProcessor processor = new SendTaskElementProcessor(writer);
    processor.onActivated(sendTask, ctx);

    verify(jobBehavior).createActivityJob(jobProps, ctx);
    verify(activityInstanceBehavior).onActivated(sendTask, ctx);
    verify(activityInstanceBehavior, never()).toCompleting(ctx);
  }

  @Test
  void sendTaskPublishModeUsesRealCatchEventBehaviorWithLocalOnlyPayloadAndCompletes() {
    final CatchEventBehavior realCatch =
        new CatchEventBehavior(writer, variableBehavior, mock(TimerDueDateChecker.class), jobBehavior);
    when(behavior.catchEvent()).thenReturn(realCatch);

    final BpmnSendTask sendTask = new BpmnSendTask("send-pub");
    final BpmnIntermediateThrowEvent.MessagePublishProperties props =
        new BpmnIntermediateThrowEvent.MessagePublishProperties();
    props.setMessageName("notify");
    props.setCorrelationKeyExpression(mockExpr("corr-42"));
    sendTask.setMessagePublishProperties(props);

    final ActivityContent ctx =
        new ActivityContent(baseRecord("send-pub", BpmnElementType.SEND_TASK), REQ_ID);
    when(variableBehavior.getDirectVariable(ctx)).thenReturn(Map.of("localOnly", "yes"));

    final SendTaskElementProcessor processor = new SendTaskElementProcessor(writer);
    processor.onActivated(sendTask, ctx);

    final ArgumentCaptor<MessageDistributeCorrelateRecord> captor =
        ArgumentCaptor.forClass(MessageDistributeCorrelateRecord.class);
    verify(writer).addCommand(anyLong(), any(), eq(REQ_ID), captor.capture());
    assertEquals("notify", captor.getValue().getMessageName());
    assertEquals("corr-42", captor.getValue().getCorrelationKey());
    final Map<String, Object> payload = DocumentUtil.convertToMap(captor.getValue().getVariablesBuffer());
    assertEquals(Map.of("localOnly", "yes"), payload);
    verify(variableBehavior).getDirectVariable(ctx);
    verify(activityInstanceBehavior).onActivated(sendTask, ctx);
    verify(activityInstanceBehavior).toCompleting(ctx);
  }

  @Test
  void endEventProcessorSupportsJobPublishAndSignalModesAndWritesHistory() {
    final CatchEventBehavior realCatch =
        new CatchEventBehavior(writer, variableBehavior, mock(TimerDueDateChecker.class), jobBehavior);
    when(behavior.catchEvent()).thenReturn(realCatch);
    final EndEventElementProcessor processor = new EndEventElementProcessor(writer);

    // 1) Message job mode -> stays active
    final BpmnEndEvent msgJobEnd = new BpmnEndEvent("end-job");
    msgJobEnd.setEventType(com.anyilanxin.orcheng.bpm.common.BpmnEventType.MESSAGE);
    final BpmnJobProperties jobProps = new BpmnJobProperties();
    msgJobEnd.setJobProperties(jobProps);
    final ActivityContent jobCtx =
        new ActivityContent(baseRecord("end-job", BpmnElementType.END_EVENT), REQ_ID);
    when(jobBehavior.createActivityJob(jobProps, jobCtx)).thenReturn(Either.right(true));
    processor.onActivated(msgJobEnd, jobCtx);
    verify(jobBehavior).createActivityJob(jobProps, jobCtx);
    verify(activityInstanceBehavior).onActivated(msgJobEnd, jobCtx);
    verify(activityInstanceBehavior, never()).toCompleting(jobCtx);

    // 2) Message publish mode -> local payload only & completes
    final BpmnEndEvent msgPubEnd = new BpmnEndEvent("end-pub");
    msgPubEnd.setEventType(com.anyilanxin.orcheng.bpm.common.BpmnEventType.MESSAGE);
    final BpmnIntermediateThrowEvent.MessagePublishProperties pubProps =
        new BpmnIntermediateThrowEvent.MessagePublishProperties();
    pubProps.setMessageName("orderDone");
    pubProps.setCorrelationKeyExpression(mockExpr("ord-1"));
    msgPubEnd.setMessagePublishProperties(pubProps);
    final ActivityContent pubCtx =
        new ActivityContent(baseRecord("end-pub", BpmnElementType.END_EVENT), REQ_ID);
    when(variableBehavior.getDirectVariable(pubCtx)).thenReturn(Map.of("status", "ok"));
    processor.onActivated(msgPubEnd, pubCtx);
    final ArgumentCaptor<MessageDistributeCorrelateRecord> msgCaptor =
        ArgumentCaptor.forClass(MessageDistributeCorrelateRecord.class);
    verify(writer).addCommand(anyLong(), any(), eq(REQ_ID), msgCaptor.capture());
    assertEquals(
        Map.of("status", "ok"),
        DocumentUtil.convertToMap(msgCaptor.getValue().getVariablesBuffer()));
    verify(activityInstanceBehavior).toCompleting(pubCtx);

    // 3) Signal end event -> local payload only & completes
    final BpmnEndEvent sigEnd = new BpmnEndEvent("end-sig");
    sigEnd.setEventType(com.anyilanxin.orcheng.bpm.common.BpmnEventType.SIGNAL);
    final BpmnSignal doneSignal = new BpmnSignal("sig-1");
    doneSignal.setSignalName("sigDone");
    sigEnd.setSignal(doneSignal);
    final ActivityContent sigCtx =
        new ActivityContent(baseRecord("end-sig", BpmnElementType.END_EVENT), REQ_ID);
    when(variableBehavior.getDirectVariable(sigCtx)).thenReturn(Map.of("k", 7));
    processor.onActivated(sigEnd, sigCtx);
    final ArgumentCaptor<SignalDistributeCorrelateRecord> sigCaptor =
        ArgumentCaptor.forClass(SignalDistributeCorrelateRecord.class);
    verify(writer).addCommand(anyLong(), any(), eq(REQ_ID), sigCaptor.capture());
    assertEquals("sigDone", sigCaptor.getValue().getSignalName());
    final Map<String, Object> sigPayload =
        DocumentUtil.convertToMap(sigCaptor.getValue().getVariablesBuffer());
    assertEquals(1, sigPayload.size());
    assertEquals(7L, ((Number) sigPayload.get("k")).longValue());
    verify(activityInstanceBehavior).toCompleting(sigCtx);

    processor.onCompleted(sigEnd, sigCtx);
    verify(variableBehavior).variableHistory(sigCtx);
  }

  @Test
  void catchEventBehaviorLeavesPayloadEmptyWhenNoLocalVariables() {
    final CatchEventBehavior realCatch =
        new CatchEventBehavior(writer, variableBehavior, mock(TimerDueDateChecker.class), jobBehavior);
    final BpmnIntermediateThrowEvent throwEvent = new BpmnIntermediateThrowEvent("throw-empty");
    final BpmnIntermediateThrowEvent.MessagePublishProperties pubProps =
        new BpmnIntermediateThrowEvent.MessagePublishProperties();
    pubProps.setMessageName("emptyMsg");
    pubProps.setCorrelationKeyExpression(mockExpr("c1"));
    throwEvent.setMessagePublishProperties(pubProps);

    final ActivityContent ctx =
        new ActivityContent(
            baseRecord("throw-empty", BpmnElementType.INTERMEDIATE_THROW_EVENT), REQ_ID);
    when(variableBehavior.getDirectVariable(ctx)).thenReturn(Map.of());

    final Either<String, Boolean> result = realCatch.handleThrowEvent(throwEvent, ctx);
    assertTrue(result.isRight() && result.get());

    final ArgumentCaptor<MessageDistributeCorrelateRecord> captor =
        ArgumentCaptor.forClass(MessageDistributeCorrelateRecord.class);
    verify(writer).addCommand(anyLong(), any(), eq(REQ_ID), captor.capture());
    assertTrue(
        DocumentUtil.convertToMap(captor.getValue().getVariablesBuffer()).isEmpty(),
        "Expected empty msgpack payload when no local variables exist");
  }

  @Test
  void intermediateCatchEventConnectedToGatewayCompletesWithoutSubscribing() {
    final BpmnCatchEventElement catchEvent = new BpmnCatchEventElement("c1");
    catchEvent.setConnectedToEventBasedGateway(true);
    final ActivityContent ctx =
        new ActivityContent(
            baseRecord("c1", BpmnElementType.INTERMEDIATE_CATCH_EVENT), REQ_ID);

    final IntermediateCatchEventProcessor processor = new IntermediateCatchEventProcessor(writer);
    processor.onActivated(catchEvent, ctx);

    verify(catchEventBehavior, never()).subscribeCatchEvent(any(), any());
    verify(activityInstanceBehavior).onActivated(catchEvent, ctx);
    verify(activityInstanceBehavior).toCompleting(ctx);
  }

  @Test
  void eventBasedGatewaySubscribesCandidatesRollsBackOnErrorAndDoesNotFanOutOnCompleted() {
    final BpmnCatchEventElement c1 = new BpmnCatchEventElement("c-msg");
    final BpmnCatchEventElement c2 = new BpmnCatchEventElement("c-timer");
    final BpmnEventBasedGateway gateway = new BpmnEventBasedGateway("ebg-1");
    gateway.setEvents(List.of(c1, c2));
    final ActivityContent ctx =
        new ActivityContent(baseRecord("ebg-1", BpmnElementType.EVENT_BASED_GATEWAY), REQ_ID);

    final EventBasedGatewayElementProcessor processor = new EventBasedGatewayElementProcessor(writer);

    // 正常订阅
    when(catchEventBehavior.subscribeCatchEvent(c1, ctx, "c-msg")).thenReturn(Either.right(true));
    when(catchEventBehavior.subscribeCatchEvent(c2, ctx, "c-timer")).thenReturn(Either.right(true));
    processor.onActivated(gateway, ctx);
    verify(catchEventBehavior).subscribeCatchEvent(c1, ctx, "c-msg");
    verify(catchEventBehavior).subscribeCatchEvent(c2, ctx, "c-timer");
    verify(activityInstanceBehavior).onActivated(gateway, ctx);

    // 任一分支失败 -> 回滚 + incident
    when(catchEventBehavior.subscribeCatchEvent(c2, ctx, "c-timer"))
        .thenReturn(Either.left("bad timer"));
    processor.onActivated(gateway, ctx);
    verify(catchEventBehavior).unsubscribeEvent(ctx);
    verify(incidentBehavior)
        .createActivityIncident(ctx, ActivityInstanceLifeCycle.ACTIVATED, "bad timer");

    // onCompleted 仅完成网关，不扇出所有出边，并补检流程实例是否已无活跃子节点
    processor.onCompleted(gateway, ctx);
    verify(sequenceFlowBehavior, never()).onTaking(any(), any(), any());
    verify(activityInstanceBehavior).onCompleted(ctx);
    verify(activityInstanceBehavior).tryCompleteProcessInstanceIfNoChildren(ctx);
    verify(variableBehavior).variableHistory(ctx);

    // onTerminating 清理所有未决订阅
    processor.onTerminating(gateway, ctx);
    verify(activityInstanceBehavior).onTerminating(ctx);
    verify(activityInstanceBehavior).toTerminated(ctx);
  }

  @Test
  void sendTaskOnTerminatedDelegatesToActivityInstanceBehavior() {
    final BpmnSendTask sendTask = new BpmnSendTask("send-term");
    final ActivityContent ctx =
        new ActivityContent(baseRecord("send-term", BpmnElementType.SEND_TASK), REQ_ID);
    final SendTaskElementProcessor processor = new SendTaskElementProcessor(writer);

    processor.onTerminated(sendTask, ctx);
    verify(activityInstanceBehavior).onTerminated(ctx);
  }

  @Test
  void eventBasedGatewayCompletesProcessInstanceWhenNoChildrenRemain() {
    final ImmutableProcessInstanceRepository processRepo =
        mock(ImmutableProcessInstanceRepository.class);
    when(repository.processInstanceRepository()).thenReturn(processRepo);
    final ProcessInstanceRecord piRecord = new ProcessInstanceRecord().setProcessInstanceId(201L);
    when(processRepo.getRecord(201L)).thenReturn(piRecord);
    when(activityRepo.getProcessInstanceChildCount(201L)).thenReturn(false);

    final ActivityInstanceBehavior realActivityBehavior =
        new ActivityInstanceBehavior(jobBehavior, writer, incidentBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(realActivityBehavior);

    final BpmnEventBasedGateway gateway = new BpmnEventBasedGateway("ebg-last");
    final ActivityContent ctx =
        new ActivityContent(baseRecord("ebg-last", BpmnElementType.EVENT_BASED_GATEWAY), REQ_ID);
    final EventBasedGatewayElementProcessor processor =
        new EventBasedGatewayElementProcessor(writer);

    processor.onCompleted(gateway, ctx);
    verify(writer)
        .addCommand(eq(201L), eq(ProcessInstanceLifeCycle.COMPLETING), eq(REQ_ID), eq(piRecord));
    assertEquals(java.util.Set.of(101L), piRecord.getEndActivityInstanceIds());
    assertEquals(java.util.Set.of("ebg-last"), piRecord.getEndActivityDefinitionKeys());

    // 若仍有活跃子节点则不触发流程实例 COMPLETING
    when(activityRepo.getProcessInstanceChildCount(201L)).thenReturn(true);
    realActivityBehavior.tryCompleteProcessInstanceIfNoChildren(ctx);
    verify(writer, org.mockito.Mockito.times(1))
        .addCommand(eq(201L), eq(ProcessInstanceLifeCycle.COMPLETING), eq(REQ_ID), eq(piRecord));

    // 若活动隶属于子流程（非直属流程实例）则不直接完结流程实例
    when(activityRepo.getProcessInstanceChildCount(201L)).thenReturn(false);
    final ActivityInstanceRecord subChild = baseRecord("ebg-sub", BpmnElementType.EVENT_BASED_GATEWAY);
    subChild.setParentActivityInstanceId(999L);
    realActivityBehavior.tryCompleteProcessInstanceIfNoChildren(new ActivityContent(subChild, REQ_ID));
    verify(writer, org.mockito.Mockito.times(1))
        .addCommand(eq(201L), eq(ProcessInstanceLifeCycle.COMPLETING), eq(REQ_ID), eq(piRecord));
  }

  @Test
  void catchEventBehaviorRejectsBlankNamesAndBlankOrDefaultCorrelationKeys() {
    final CatchEventBehavior realCatch =
        new CatchEventBehavior(writer, variableBehavior, mock(TimerDueDateChecker.class), jobBehavior);
    final ActivityContent ctx =
        new ActivityContent(baseRecord("node-1", BpmnElementType.INTERMEDIATE_CATCH_EVENT), REQ_ID);

    // 1) publishMessage 动态空消息名
    final BpmnIntermediateThrowEvent.MessagePublishProperties blankPubMsg =
        new BpmnIntermediateThrowEvent.MessagePublishProperties();
    blankPubMsg.setMessageNameExpression(mockExpr("   "));
    blankPubMsg.setCorrelationKeyExpression(mockExpr("k1"));
    assertTrue(realCatch.publishMessage(blankPubMsg, ctx).isLeft());

    // 2) throwSignal 动态空信号名
    final BpmnSignal blankSig = new BpmnSignal("sig-blank");
    blankSig.setSignalNameExpression(mockExpr(""));
    assertTrue(realCatch.throwSignal(blankSig, ctx).isLeft());

    // 3) subscribeMessageEvent 空消息名 / 空关联键 / 默认占位关联键
    final BpmnMessage blankSubMsg = new BpmnMessage("msg-blank");
    blankSubMsg.setMessageNameExpression(mockExpr(" "));
    blankSubMsg.setCorrelationKeyExpression(mockExpr("k1"));
    assertTrue(realCatch.subscribeMessageEvent(blankSubMsg, ctx).isLeft());

    final BpmnMessage blankCorrMsg = new BpmnMessage("msg-blank-corr");
    blankCorrMsg.setMessageName("orderMsg");
    blankCorrMsg.setCorrelationKeyExpression(mockExpr("  "));
    assertTrue(realCatch.subscribeMessageEvent(blankCorrMsg, ctx).isLeft());

    final BpmnMessage defaultCorrMsg = new BpmnMessage("msg-default-corr");
    defaultCorrMsg.setMessageName("orderMsg");
    defaultCorrMsg.setCorrelationKeyExpression(
        mockExpr(MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY));
    assertTrue(realCatch.subscribeMessageEvent(defaultCorrMsg, ctx).isLeft());

    // 4) subscribeSignalEvent 空信号名
    assertTrue(realCatch.subscribeSignalEvent(blankSig, ctx, "catch-sig").isLeft());

    // 5) subscribeBoundaryEvent 空消息名 / 空或默认关联键 / 空信号名
    final BpmnBoundaryEvent bBlankMsg = new BpmnBoundaryEvent("b-msg-blank");
    bBlankMsg.setMessage(blankSubMsg);
    assertTrue(realCatch.subscribeBoundaryEvent(List.of(bBlankMsg), ctx).isLeft());

    final BpmnBoundaryEvent bBlankCorr = new BpmnBoundaryEvent("b-corr-blank");
    bBlankCorr.setMessage(blankCorrMsg);
    assertTrue(realCatch.subscribeBoundaryEvent(List.of(bBlankCorr), ctx).isLeft());

    final BpmnBoundaryEvent bDefaultCorr = new BpmnBoundaryEvent("b-corr-default");
    bDefaultCorr.setMessage(defaultCorrMsg);
    assertTrue(realCatch.subscribeBoundaryEvent(List.of(bDefaultCorr), ctx).isLeft());

    final BpmnBoundaryEvent bBlankSig = new BpmnBoundaryEvent("b-sig-blank");
    bBlankSig.setSignal(blankSig);
    assertTrue(realCatch.subscribeBoundaryEvent(List.of(bBlankSig), ctx).isLeft());

    verify(writer, never()).addCommand(anyLong(), any(), anyLong(), any());
    verify(writer, never()).addEvent(anyLong(), any(), anyLong(), any());
  }

  private static ScriptExpression mockExpr(final String value) {
    final ScriptExpression expr = mock(ScriptExpression.class);
    when(expr.evaluateString(any())).thenReturn(Either.right(value));
    return expr;
  }

  private static ActivityInstanceRecord baseRecord(final String defKey, final BpmnElementType type) {
    return new ActivityInstanceRecord()
        .setActivityInstanceId(101L)
        .setProcessInstanceId(201L)
        .setRootProcessInstanceId(201L)
        .setParentActivityInstanceId(201L)
        .setProcessDefinitionId(10L)
        .setProcessDefinitionKey("proc-p1")
        .setActivityDefinitionKey(defKey)
        .setActivityDefinitionType(type)
        .setTenantId("t1");
  }
}
