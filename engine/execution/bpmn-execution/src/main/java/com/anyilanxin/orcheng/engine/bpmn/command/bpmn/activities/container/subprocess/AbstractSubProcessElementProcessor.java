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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.BpmnContainerActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 子流程模板基类（Template Method）：复用内嵌子流程与事务子流程共通的 I/O、边界/事件子流程订阅、子节点收口与常规终止批。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public abstract class AbstractSubProcessElementProcessor
    implements BpmnContainerActivityElementProcessor<BpmnContainer> {
  protected final LogEventWriter writer;
  protected final BatchBehavior batchBehavior;
  protected final VariableBehavior variableBehavior;
  protected final ImmutableActivityInstanceRepository activityInstance;
  protected final ImmutableProcessInstanceRepository processInstanceState;
  protected final CatchEventBehavior catchEventBehavior;
  protected final SequenceFlowBehavior sequenceFlowBehavior;
  protected final InputOutputBehavior inputOutputBehavior;
  protected final ActivityInstanceBehavior activityInstanceBehavior;
  protected final IncidentBehavior incidentBehavior;

  protected AbstractSubProcessElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    batchBehavior = behavior.batchBehavior();
    sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    processInstanceState = repository.processInstanceRepository();
    variableBehavior = behavior.variableBehavior();
    activityInstance = repository.instanceRepository();
    catchEventBehavior = behavior.catchEvent();
    inputOutputBehavior = behavior.inputOutputBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    incidentBehavior = behavior.incidentBehavior();
  }

  /** 子流程类型中文标签（用于诊断消息）。 */
  protected abstract String containerLabel();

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
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(final BpmnContainer element, final ActivityContent activityContext) {
    final BpmnStartEvent noneStartEvent = element.getNoneStartEvent();
    if (noneStartEvent == null) {
      incidentBehavior.createActivityIncident(
          activityContext,
          ActivityInstanceLifeCycle.ACTIVATED,
          containerLabel() + "[" + element.getId() + "]未定义空开始事件");
      return;
    }
    final Either<String, Boolean> either =
        catchEventBehavior.subscribeBoundaryEvent(element.getBoundaryEvents(), activityContext);
    if (either.isLeft()) {
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, either.getLeft());
      return;
    }
    final Either<String, Boolean> eventSubs =
        catchEventBehavior.subscribeEventSubProcesses(element, activityContext);
    if (eventSubs.isLeft()) {
      catchEventBehavior.unsubscribeEvent(activityContext);
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, eventSubs.getLeft());
      return;
    }
    if (Boolean.FALSE.equals(eventSubs.get())) {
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
    newInstanceRecord.setActivityDefinitionKey(noneStartEvent.getId());
    newInstanceRecord.setActivityDefinitionName(noneStartEvent.getName());
    newInstanceRecord.setActivityDefinitionType(noneStartEvent.getElementType());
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
    // 非中断型事件子流程或异步补偿处理器仍在运行时，父容器须等待全部子节点收口（BPMN 2.0.2 §13.5.4 / §10.4.5）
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
    inputOutputBehavior
        .createActivityOutput(element, activityContext)
        .ifRight(
            _ -> {
              final ActivityInstanceRecord value = activityContext.getValue();
              value.setEndTime(writer.millis());
              if (activityContext.isFeedBackParentActivityInstance()) {
                activityInstanceBehavior.onCompleted(activityContext);
                final ActivityInstanceRecord parentActivity =
                    activityInstance.getRecord(
                        activityContext.getFeedBackParentActivityInstanceId());
                writer.addCommand(
                    parentActivity.getActivityInstanceId(),
                    ActivityInstanceLifeCycle.COMPLETING,
                    activityContext.getRequestId(),
                    parentActivity);
              } else {
                sequenceFlowBehavior.onTaking(
                    element, activityContext, activityInstanceBehavior::onCompleted);
              }
              variableBehavior.variableHistory(activityContext);
            });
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
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    value.setState(ActivityInstanceState.TERMINATED);
    value.setLifeCycle(ActivityInstanceLifeCycle.TERMINATED);
    writer.addEvent(
        activityContext.getActivityInstanceId(),
        ActivityInstanceLifeCycle.TERMINATED,
        activityContext.getRequestId(),
        value);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
