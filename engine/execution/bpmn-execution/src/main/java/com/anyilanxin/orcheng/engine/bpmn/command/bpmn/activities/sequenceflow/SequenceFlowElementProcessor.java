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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.sequenceflow;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengExecutionListenerEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnFlowNode;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSequenceFlow;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceListenerType;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;

/**
 * 处理连线
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class SequenceFlowElementProcessor
    implements BpmnActivityElementProcessor<BpmnSequenceFlow> {
  private final LogEventWriter writer;
  private final Behavior behavior;
  private final JobBehavior jobBehavior;
  private final VariableBehavior variableBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final BatchBehavior batchBehavior;
  private final ImmutableProcessInstanceRepository processInstanceState;

  public SequenceFlowElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    behavior = writer.behavior();
    processInstanceState = writer.getRepository().processInstanceRepository();
    jobBehavior = behavior.jobBehavior();
    variableBehavior = behavior.variableBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    batchBehavior = behavior.batchBehavior();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.SEQUENCE_FLOW;
  }

  @Override
  public Class<BpmnSequenceFlow> getType() {
    return BpmnSequenceFlow.class;
  }

  @Override
  public void onTaking(final BpmnSequenceFlow element, final ActivityContent activityContext) {
    // 仅带 take 监听器的顺序流在 TAKING 期需要落库以便取消实例时回收；先写 listenerType 再发事件，供 applier 判定
    final var takeListeners = element.getExecutionListeners(OrchengExecutionListenerEventType.take);
    final boolean hasTakeListeners = takeListeners != null && !takeListeners.isEmpty();
    final ActivityInstanceRecord newInstanceRecord = activityContext.getValue();
    newInstanceRecord.setState(ActivityInstanceState.TAKING);
    newInstanceRecord.setStartTime(writer.millis());
    if (hasTakeListeners) {
      newInstanceRecord.setListenerType(ActivityInstanceListenerType.TAKE);
      newInstanceRecord.setListenerIndex(0);
    } else {
      newInstanceRecord.setListenerType(ActivityInstanceListenerType.UNKNOW);
      newInstanceRecord.setListenerIndex(-1);
    }
    writer.addEvent(
        newInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.TAKING,
        activityContext.getRequestId(),
        newInstanceRecord);

    if (hasTakeListeners) {
      // 触发监听器
      writer.addCommand(
          newInstanceRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.LISTENER_CREATE,
          activityContext.getRequestId(),
          newInstanceRecord);
    } else {
      writer.addCommand(
          newInstanceRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.TAKEN,
          activityContext.getRequestId(),
          newInstanceRecord);
    }
  }

  private final ActivityInstanceRecord nextInstanceScratch = new ActivityInstanceRecord();

  @Override
  public void onTaken(final BpmnSequenceFlow element, final ActivityContent activityContext) {
    // 激活下一个元素
    final BpmnFlowNode target = element.getTarget();

    final ActivityInstanceRecord nextInstanceRecord =
        activityContext.copyBaseInto(nextInstanceScratch);
    nextInstanceRecord.setParentActivityInstanceId(activityContext.getParentActivityInstanceId());
    nextInstanceRecord.setActivityInstanceId(
        writer.nextShardKey(activityContext.getProcessInstanceId()));
    // 添加TAKEN事件（带 take 监听器时标记 TAKE 供 TakenApplier 对称删除活跃行，无监听器时跳过空删墓碑）
    final var takeListeners = element.getExecutionListeners(OrchengExecutionListenerEventType.take);
    final ActivityInstanceRecord newInstanceRecord = activityContext.getValue();
    newInstanceRecord.setState(ActivityInstanceState.TAKEN);
    newInstanceRecord.setEndTime(writer.millis());
    if (takeListeners != null && !takeListeners.isEmpty()) {
      newInstanceRecord.setListenerType(ActivityInstanceListenerType.TAKE);
    }
    writer.addEvent(
        newInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.TAKEN,
        activityContext.getRequestId(),
        newInstanceRecord);

    nextInstanceRecord.setSequenceCounter(
        processInstanceState.getSequenceCounter(activityContext.getProcessInstanceId()));
    nextInstanceRecord.setState(ActivityInstanceState.ACTIVE);
    nextInstanceRecord.setActivityDefinitionType(target.getElementType());
    nextInstanceRecord.setActivityDefinitionName(target.getName());
    nextInstanceRecord.setActivityDefinitionKey(target.getId());
    nextInstanceRecord.setStartActivityInstanceId(activityContext.getActivityInstanceId());
    nextInstanceRecord.setStartActivityDefinitionKey(activityContext.getActivityDefinitionKey());
    writer.addCommand(
        nextInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        activityContext.getRequestId(),
        nextInstanceRecord);
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(final BpmnSequenceFlow element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(final BpmnSequenceFlow element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
