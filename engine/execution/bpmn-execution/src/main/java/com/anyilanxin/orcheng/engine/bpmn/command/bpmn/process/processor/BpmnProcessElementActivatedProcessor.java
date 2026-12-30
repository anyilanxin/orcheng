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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnFlowNode;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.BpmnProcessElementAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 流程元素已激活命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnProcessElementActivatedProcessor extends BpmnProcessElementAbstractProcessor {
  private final LogEventWriter writer;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final SequenceFlowBehavior sequenceFlowBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final IncidentBehavior incidentBehavior;
  private final ImmutableProcessInstanceRepository processInstance;

  public BpmnProcessElementActivatedProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    catchEventBehavior = behavior.catchEvent();
    incidentBehavior = behavior.incidentBehavior();
    processInstance = writer.getRepository().processInstanceRepository();
  }

  @Override
  public ProcessInstanceLifeCycle processState() {
    return ProcessInstanceLifeCycle.ACTIVATED;
  }

  @Override
  public void process(
      final BpmnProcess element, final BusinessLogRecord<ProcessInstanceRecord> logRecord) {
    final ProcessInstanceRecord record = logRecord.getValue();
    final long requestId = logRecord.getRequestId();
    if (!element.getEventSubprocesses().isEmpty()) {
      final ActivityInstanceRecord processScope =
          new ActivityInstanceRecord()
              .setActivityInstanceId(record.getProcessInstanceId())
              .setProcessInstanceId(record.getProcessInstanceId())
              .setRootProcessInstanceId(record.getRootProcessInstanceId())
              .setProcessDefinitionId(record.getProcessDefinitionId())
              .setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer())
              .setActivityDefinitionKey(element.getId())
              .setTenantId(record.getTenantIdBuffer());
      final Either<String, Boolean> subscribed =
          catchEventBehavior.subscribeEventSubProcesses(
              element, new ActivityContent(processScope, requestId));
      if (subscribed.isLeft()) {
        incidentBehavior.createProcessInstanceIncident(
            record, ProcessInstanceLifeCycle.ACTIVATED, subscribed.getLeft(), requestId);
        return;
      }
      if (Boolean.FALSE.equals(subscribed.get())) {
        // 中断型条件事件子流程激活期即刻触发：先标记流程 ACTIVE 再跳过常规起始节点
        writer.addEvent(
            record.getProcessInstanceId(), ProcessInstanceLifeCycle.ACTIVATED, requestId, record);
        return;
      }
    }
    final Set<String> targetElementIds = record.getStartActivityDefinitionKeys();
    if (targetElementIds.size() == 1) {
      final String targetElementId = targetElementIds.iterator().next();
      final BpmnFlowNode flowNode = element.getElementById(targetElementId, BpmnFlowNode.class);
      final ActivityInstanceRecord currentRecord =
          onActivating(
              flowNode,
              record,
              flowNode.getElementType() == BpmnElementType.SEQUENCE_FLOW
                  ? ActivityInstanceState.TAKING
                  : ActivityInstanceState.ACTIVE,
              requestId,
              singleStartScratch);
      record.setStartActivityDefinitionKey(currentRecord.getActivityDefinitionKeyBuffer());
      record.setStartActivityInstanceId(currentRecord.getActivityInstanceId());
      writer.addEvent(
          record.getProcessInstanceId(), ProcessInstanceLifeCycle.ACTIVATED, requestId, record);
      writer.addCommand(
          currentRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.ACTIVATING,
          requestId,
          currentRecord);
      return;
    }
    final List<ActivityInstanceRecord> records = new ArrayList<>(targetElementIds.size());
    for (final String targetElementId : targetElementIds) {
      final BpmnFlowNode flowNode = element.getElementById(targetElementId, BpmnFlowNode.class);
      final ActivityInstanceRecord currentRecord =
          onActivating(
              flowNode,
              record,
              flowNode.getElementType() == BpmnElementType.SEQUENCE_FLOW
                  ? ActivityInstanceState.TAKING
                  : ActivityInstanceState.ACTIVE,
              requestId,
              new ActivityInstanceRecord());
      records.add(currentRecord);
      record.setStartActivityDefinitionKey(currentRecord.getActivityDefinitionKeyBuffer());
      record.setStartActivityInstanceId(currentRecord.getActivityInstanceId());
    }
    writer.addEvent(
        record.getProcessInstanceId(), ProcessInstanceLifeCycle.ACTIVATED, requestId, record);
    for (final ActivityInstanceRecord currentRecord : records) {
      writer.addCommand(
          currentRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.ACTIVATING,
          requestId,
          currentRecord);
    }
  }

  private final ActivityInstanceRecord singleStartScratch = new ActivityInstanceRecord();

  /** 激活某个节点 */
  private ActivityInstanceRecord onActivating(
      final BpmnFlowNode flowNode,
      final ProcessInstanceRecord record,
      final ActivityInstanceState state,
      final long requestId,
      final ActivityInstanceRecord newInstanceRecord) {
    newInstanceRecord.reset();
    newInstanceRecord.setActivityInstanceId(writer.nextShardKey(record.getProcessInstanceId()));
    newInstanceRecord.setSequenceCounter(
        processInstance.getSequenceCounter(record.getProcessInstanceId()));
    newInstanceRecord.setActivityDefinitionKey(flowNode.getId());
    newInstanceRecord.setActivityDefinitionName(flowNode.getName());
    newInstanceRecord.setActivityDefinitionType(flowNode.getElementType());
    if (state == ActivityInstanceState.ACTIVE) {
      newInstanceRecord.setLifeCycle(ActivityInstanceLifeCycle.ACTIVATING);
    } else {
      newInstanceRecord.setLifeCycle(ActivityInstanceLifeCycle.TAKING);
    }
    newInstanceRecord.setStartActivityDefinitionKey(record.getProcessDefinitionKeyBuffer());
    newInstanceRecord.setStartActivityInstanceId(record.getProcessInstanceId());
    newInstanceRecord.setParentActivityInstanceId(record.getProcessInstanceId());
    newInstanceRecord.setState(state);
    newInstanceRecord.setProcessInstanceId(record.getProcessInstanceId());
    newInstanceRecord.setRootProcessInstanceId(record.getRootProcessInstanceId());
    newInstanceRecord.setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer());
    newInstanceRecord.setProcessDefinitionId(record.getProcessDefinitionId());
    newInstanceRecord.setTenantId(record.getTenantIdBuffer());
    return newInstanceRecord;
  }
}
