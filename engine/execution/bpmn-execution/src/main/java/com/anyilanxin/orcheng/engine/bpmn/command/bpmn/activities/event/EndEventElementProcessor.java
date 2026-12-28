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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.Loggers;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.utils.Either;
import org.slf4j.Logger;

/**
 * 结束事件元素处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class EndEventElementProcessor implements BpmnActivityElementProcessor<BpmnEndEvent> {
  private final LogEventWriter writer;
  private final Behavior behavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private static final Logger LOG = Loggers.BPMN_LOGGER;
  private final InputOutputBehavior inputOutputBehavior;
  private final BatchBehavior batchBehavior;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final JobBehavior jobBehavior;
  private final IncidentBehavior incidentBehavior;

  public EndEventElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    behavior = writer.behavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    inputOutputBehavior = behavior.inputOutputBehavior();
    batchBehavior = behavior.batchBehavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    jobBehavior = behavior.jobBehavior();
    incidentBehavior = behavior.incidentBehavior();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.END_EVENT;
  }

  @Override
  public Class<BpmnEndEvent> getType() {
    return BpmnEndEvent.class;
  }

  @Override
  public void onActivating(final BpmnEndEvent element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());

    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(final BpmnEndEvent element, final ActivityContent activityContext) {
    if (element.isMessageEndEvent()) {
      if (element.getJobProperties() != null) {
        final Either<String, Boolean> job =
            jobBehavior.createActivityJob(element.getJobProperties(), activityContext);
        if (job.isLeft()) {
          incidentBehavior.createActivityIncident(
              activityContext, ActivityInstanceLifeCycle.ACTIVATED, job.getLeft());
          return;
        }
        activityInstanceBehavior.onActivated(element, activityContext);
        return;
      }
      final Either<String, Boolean> published =
          catchEventBehavior.publishMessage(element.getMessagePublishProperties(), activityContext);
      if (published.isLeft()) {
        incidentBehavior.createActivityIncident(
            activityContext, ActivityInstanceLifeCycle.ACTIVATED, published.getLeft());
        return;
      }
    } else if (element.isSignalEndEvent()) {
      final Either<String, Boolean> thrown =
          catchEventBehavior.throwSignal(element.getSignal(), activityContext);
      if (thrown.isLeft()) {
        incidentBehavior.createActivityIncident(
            activityContext, ActivityInstanceLifeCycle.ACTIVATED, thrown.getLeft());
        return;
      }
    }
    activityInstanceBehavior.onActivated(element, activityContext);
    activityInstanceBehavior.toCompleting(activityContext);
  }

  @Override
  public void onCompleting(final BpmnEndEvent element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(final BpmnEndEvent element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    activityInstanceBehavior.onCompletedAndTryToParentCompleting(element, activityContext);
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(final BpmnEndEvent element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(final BpmnEndEvent element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
