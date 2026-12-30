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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.eventsubprocess;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengExecutionListenerEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation.CompensationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.BpmnContainerActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceListenerType;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 事件子流程元素处理器（BPMN 2.0.2 §10.2.5 / §13.5.4）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class EventSubProcessElementProcessor
    implements BpmnContainerActivityElementProcessor<BpmnContainer> {
  private final LogEventWriter writer;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final InputOutputBehavior inputOutputBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final CompensationBehavior compensationBehavior;
  private final BatchBehavior batchBehavior;
  private final IncidentBehavior incidentBehavior;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableProcessInstanceRepository processInstanceState;

  public EventSubProcessElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    inputOutputBehavior = behavior.inputOutputBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    compensationBehavior = behavior.compensationBehavior();
    batchBehavior = behavior.batchBehavior();
    incidentBehavior = behavior.incidentBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    activityInstance = repository.instanceRepository();
    processInstanceState = repository.processInstanceRepository();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.EVENT_SUB_PROCESS;
  }

  @Override
  public Class<BpmnContainer> getType() {
    return BpmnContainer.class;
  }

  @Override
  public void onActivating(final BpmnContainer element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    final BpmnStartEvent startEvent = element.getStartEvents().getFirst();
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());
    if (startEvent.isInterrupting() && startEvent.getEventType() != BpmnEventType.COMPENSATION) {
      activityInstanceBehavior.onActivatingNoListener(element, activityContext);
      // 仅卸载同父容器下兄弟事件子流程订阅，保留父子流程自身边界事件订阅
      catchEventBehavior.unsubscribeEventSubProcesses(
          value.getParentActivityInstanceId(), activityContext.getRequestId());
      final boolean parentIsProcess =
          value.getParentActivityInstanceId() == value.getProcessInstanceId();
      batchBehavior.createEventSubProcessInterruptBatch(activityContext, parentIsProcess);
      return;
    }
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivatingAfter(
      final BpmnContainer element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    final var startListeners =
        element.getExecutionListeners(OrchengExecutionListenerEventType.start);
    if (startListeners != null && !startListeners.isEmpty()) {
      value.setListenerType(ActivityInstanceListenerType.START);
      value.setListenerIndex(0);
      writer.addCommand(
          value.getActivityInstanceId(),
          ActivityInstanceLifeCycle.LISTENER_CREATE,
          activityContext.getRequestId(),
          value);
      return;
    }
    value.setListenerType(ActivityInstanceListenerType.UNKNOW);
    value.setListenerIndex(-1);
    writer.addCommand(
        value.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATED,
        activityContext.getRequestId(),
        value);
  }

  @Override
  public void onActivated(final BpmnContainer element, final ActivityContent activityContext) {
    final BpmnStartEvent startEvent = element.getStartEvents().getFirst();
    final Either<String, Boolean> nested =
        catchEventBehavior.subscribeEventSubProcesses(element, activityContext);
    if (nested.isLeft()) {
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, nested.getLeft());
      return;
    }
    if (Boolean.FALSE.equals(nested.get())) {
      // 嵌套中断型条件事件子流程激活期即刻触发：标记外层事件子流程 ACTIVE 并跳过内部 startEvent
      activityInstanceBehavior.onActivated(element, activityContext);
      return;
    }
    final ActivityInstanceRecord newInstanceRecord = activityContext.copyBase();
    newInstanceRecord.setParentActivityInstanceId(activityContext.getActivityInstanceId());
    newInstanceRecord.setActivityInstanceId(
        writer.nextShardKey(activityContext.getProcessInstanceId()));
    newInstanceRecord.setSequenceCounter(
        processInstanceState.getSequenceCounter(activityContext.getProcessInstanceId()));
    newInstanceRecord.setLifeCycle(ActivityInstanceLifeCycle.ACTIVATING);
    newInstanceRecord.setActivityDefinitionKey(startEvent.getId());
    newInstanceRecord.setActivityDefinitionName(startEvent.getName());
    newInstanceRecord.setActivityDefinitionType(startEvent.getElementType());
    newInstanceRecord.setStartActivityInstanceId(activityContext.getActivityInstanceId());
    newInstanceRecord.setStartActivityDefinitionKey(activityContext.getActivityDefinitionKey());

    writer.addCommand(
        newInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        activityContext.getRequestId(),
        newInstanceRecord);
    activityInstanceBehavior.onActivated(element, activityContext);
  }

  @Override
  public void onCompleting(final BpmnContainer element, final ActivityContent activityContext) {
    // 内部并行分支或嵌套非中断事件子流程仍在运行时，须等待全部子节点完成后再收口
    if (activityInstance.haveChildRecord(activityContext.getActivityInstanceId())) {
      return;
    }
    catchEventBehavior.unsubscribeEvent(activityContext);
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(final BpmnContainer element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleted(activityContext);
    if (compensationBehavior.handleIfCompensationHandlerCompleted(activityContext)) {
      variableBehavior.variableHistory(activityContext);
      return;
    }
    final long parentId = activityContext.getParentActivityInstanceId();
    if (parentId == activityContext.getProcessInstanceId()) {
      activityInstanceBehavior.tryCompleteProcessInstanceIfNoChildren(activityContext);
    } else if (!activityInstance.haveChildRecord(parentId)) {
      final ActivityInstanceRecord parentRecord = activityInstance.getRecord(parentId);
      if (parentRecord != null) {
        writer.addCommand(
            parentRecord.getActivityInstanceId(),
            ActivityInstanceLifeCycle.COMPLETING,
            activityContext.getRequestId(),
            parentRecord);
      }
    }
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(final BpmnContainer element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityInstanceBehavior.onTerminating(activityContext);
    batchBehavior.createActivityTerminatedBatch(
        activityContext, ActivityInstanceLifeCycle.TERMINATED);
  }

  @Override
  public void onTerminated(final BpmnContainer element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
