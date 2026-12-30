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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengExecutionListenerEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceListenerType;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 边界事件处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BoundaryEventProcessor
    implements BpmnActivityElementProcessor<BpmnBoundaryEvent> {
  private static final Logger LOG = LoggerFactory.getLogger(BoundaryEventProcessor.class);
  private final LogEventWriter writer;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final SequenceFlowBehavior sequenceFlowBehavior;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final BatchBehavior batchBehavior;
  private final InputOutputBehavior inputOutputBehavior;
  private final VariableBehavior variableBehavior;

  public BoundaryEventProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    activityInstance = repository.instanceRepository();
    batchBehavior = behavior.batchBehavior();
    inputOutputBehavior = behavior.inputOutputBehavior();
    variableBehavior = behavior.variableBehavior();
  }

  @Override
  public Class<BpmnBoundaryEvent> getType() {
    return BpmnBoundaryEvent.class;
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.BOUNDARY_EVENT;
  }

  @Override
  public void onActivating(final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    LOG.debug("boundary event onActivating {}", activityContext.getActivityInstanceId());
    final ActivityInstanceRecord value = activityContext.getValue();
    final long startActivityInstanceId = value.getStartActivityInstanceId();
    final ActivityInstanceRecord hostRecord = activityInstance.getRecord(startActivityInstanceId);
    if (hostRecord == null || hostRecord.getState() != ActivityInstanceState.ACTIVE) {
      // 宿主活动已非 ACTIVE（可能已被另一中断边界或终止路径抢先处理），幂等跳过，严禁先落库活动实例造成孤儿记录
      return;
    }
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    activityInstanceBehavior.onActivatingNoListener(element, activityContext);
    value.setListenerType(ActivityInstanceListenerType.START);
    value.setListenerIndex(0);
    if (element.isInterrupting()) {
      // 立即将宿主置 TERMINATED/TERMINATING 占位，防止同批 FIFO 队列中后续边界事件读到陈旧 ACTIVE 态导致双触发
      hostRecord.setState(ActivityInstanceState.TERMINATED);
      hostRecord.setLifeCycle(ActivityInstanceLifeCycle.TERMINATING);
      writer.addEvent(
          hostRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.TERMINATING,
          activityContext.getRequestId(),
          hostRecord);
      // 转向批处理
      batchBehavior.createActivityDirectTerminatedBatch(
          activityContext.getRequestId(),
          hostRecord,
          ActivityInstanceLifeCycle.TERMINATING,
          value,
          ActivityInstanceLifeCycle.ACTIVATING_AFTER);
      return;
    }
    triggerStartListenerOrActivate(element, activityContext);
  }

  @Override
  public void onActivatingAfter(
      final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    triggerStartListenerOrActivate(element, activityContext);
  }

  private void triggerStartListenerOrActivate(
      final BpmnBoundaryEvent element, final ActivityContent activityContext) {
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
  public void onActivated(final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    final ActivityInstanceRecord newInstanceRecord = activityContext.getValue();
    newInstanceRecord.setStartTime(writer.millis());
    newInstanceRecord.setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    newInstanceRecord.setState(ActivityInstanceState.ACTIVE);
    writer.addEvent(
        newInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATED,
        activityContext.getRequestId(),
        newInstanceRecord);
    writer.addCommand(
        newInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.COMPLETING,
        activityContext.getRequestId(),
        newInstanceRecord);
  }

  @Override
  public void onCompleting(final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    sequenceFlowBehavior.onTaking(element, activityContext, activityInstanceBehavior::onCompleted);
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(
      final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(final BpmnBoundaryEvent element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
