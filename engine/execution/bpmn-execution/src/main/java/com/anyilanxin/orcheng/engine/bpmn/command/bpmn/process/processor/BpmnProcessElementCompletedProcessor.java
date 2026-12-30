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

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCallActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.HistoryCleanupBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.BpmnProcessElementAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import java.util.Map;

/**
 * 流程元素已完命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnProcessElementCompletedProcessor extends BpmnProcessElementAbstractProcessor {
  private final LogEventWriter writer;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final HistoryCleanupBehavior historyCleanupBehavior;
  private final VariableBehavior variableBehavior;

  public BpmnProcessElementCompletedProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    activityInstance = repository.instanceRepository();
    bpmnResource = repository.bpmnResourceRepository();
    final Behavior behavior = writer.behavior();
    historyCleanupBehavior = behavior.historyCleanup();
    variableBehavior = behavior.variableBehavior();
  }

  @Override
  public ProcessInstanceLifeCycle processState() {
    return ProcessInstanceLifeCycle.COMPLETED;
  }

  @Override
  public void process(
      final BpmnProcess element, final BusinessLogRecord<ProcessInstanceRecord> logRecord) {
    final ProcessInstanceRecord value = logRecord.getValue();
    value.setEndTime(writer.millis());
    value.setState(ProcessInstanceState.COMPLETED);
    // 完成流程实例
    writer.addEvent(
        value.getProcessInstanceId(),
        ProcessInstanceLifeCycle.COMPLETED,
        logRecord.getRequestId(),
        value);

    if (value.getReferenceActivityInstanceId() != -1) {
      final ActivityInstanceRecord record =
          activityInstance.getRecord(value.getReferenceActivityInstanceId());
      if (record != null) {
        propagateChildVariablesToCallActivity(record, value, logRecord.getRequestId());
        writer.addCommand(
            record.getActivityInstanceId(),
            ActivityInstanceLifeCycle.COMPLETING,
            logRecord.getRequestId(),
            record);
      }
    }
    variableBehavior.variableHistory(logRecord.getRequestId(), value);
    if (element == null || element.hasCompensation()) {
      writer
          .behavior()
          .compensationBehavior()
          .scheduleCleanupIfPresent(value.getProcessInstanceId(), logRecord.getRequestId());
    }
    historyCleanupBehavior.addHistoryCleanup(value);
  }

  private void propagateChildVariablesToCallActivity(
      final ActivityInstanceRecord callActivityRecord,
      final ProcessInstanceRecord childProcess,
      final long requestId) {
    final ProcessDefinitionRuntime runtime =
        bpmnResource.getRuntime(callActivityRecord.getProcessDefinitionId());
    if (runtime == null) {
      return;
    }
    final BpmnCallActivity callActivity =
        runtime
            .executableProcess()
            .getElementById(callActivityRecord.getActivityDefinitionKey(), BpmnCallActivity.class);
    final Map<String, Object> childVars =
        variableBehavior.getVariable(
            childProcess.getProcessInstanceId(), childProcess.getProcessInstanceId());
    if (childVars == null || childVars.isEmpty()) {
      return;
    }
    if (callActivity.isPropagateAllChildVariables()) {
      variableBehavior.variableUpdate(
          callActivityRecord.getProcessInstanceId(),
          callActivityRecord.getProcessDefinitionId(),
          requestId,
          childVars);
    }
    if (callActivity.getOutputMappings() != null) {
      // 在子流程变量被 variableHistory 删除前暂存至 CallActivity 局部作用域，供 onCompleted 求值 outputMappings
      variableBehavior.variableUpdateInternal(
          new ActivityContent(callActivityRecord, requestId), childVars);
    }
  }
}
