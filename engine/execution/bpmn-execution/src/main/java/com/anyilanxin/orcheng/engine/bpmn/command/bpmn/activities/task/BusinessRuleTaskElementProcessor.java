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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBusinessRuleTask;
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
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;

/**
 * 业务规则任务元素处理器：按配置双策略分派至 {@link DmnBusinessRuleStrategy}（{@code orcheng:calledDecision}） 或 {@link
 * JobWorkerBusinessRuleStrategy}（{@code orcheng:taskDefinition}）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class BusinessRuleTaskElementProcessor
    implements BpmnActivityElementProcessor<BpmnBusinessRuleTask> {
  private final LogEventWriter writer;
  private final SequenceFlowBehavior sequenceFlowBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final BatchBehavior batchBehavior;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final InputOutputBehavior inputOutputBehavior;
  private final IncidentBehavior incidentBehavior;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final BusinessRuleTaskStrategy dmnStrategy;
  private final BusinessRuleTaskStrategy jobWorkerStrategy;

  public BusinessRuleTaskElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    this.sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    this.activityInstanceBehavior = behavior.activityInstanceBehavior();
    this.batchBehavior = behavior.batchBehavior();
    this.variableBehavior = behavior.variableBehavior();
    this.catchEventBehavior = behavior.catchEvent();
    this.inputOutputBehavior = behavior.inputOutputBehavior();
    this.incidentBehavior = behavior.incidentBehavior();
    this.activityInstance = writer.getRepository().instanceRepository();
    this.dmnStrategy = new DmnBusinessRuleStrategy(writer);
    this.jobWorkerStrategy = new JobWorkerBusinessRuleStrategy(writer);
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.BUSINESS_RULE_TASK;
  }

  @Override
  public Class<BpmnBusinessRuleTask> getType() {
    return BpmnBusinessRuleTask.class;
  }

  @Override
  public void onActivating(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    activityContext.getValue().setStartTime(writer.millis());
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    if (element.getDecisionId() != null) {
      dmnStrategy.execute(element, activityContext);
    } else if (element.getJobProperties() != null) {
      jobWorkerStrategy.execute(element, activityContext);
    } else {
      activityInstanceBehavior.onActivated(element, activityContext);
      incidentBehavior.createActivityIncident(
          activityContext,
          ActivityInstanceLifeCycle.ACTIVATED,
          "BusinessRuleTask["
              + element.getId()
              + "] must configure either orcheng:calledDecision or orcheng:taskDefinition");
    }
  }

  @Override
  public void onCompleting(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityContext.getValue().setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    activityContext.getValue().setEndTime(writer.millis());
    if (activityContext.isFeedBackParentActivityInstance()) {
      activityInstanceBehavior.onCompleted(activityContext);
      final ActivityInstanceRecord parentActivity =
          activityInstance.getRecord(activityContext.getFeedBackParentActivityInstanceId());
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
  }

  @Override
  public void onTerminating(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(
      final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    writer.addEvent(
        activityContext.getActivityInstanceId(),
        ActivityInstanceLifeCycle.TERMINATED,
        activityContext.getRequestId(),
        activityContext.getValue());
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
