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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.callactivity;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengBindingType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCallActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.*;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.BpmnContainerActivityElementProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.Map;

/**
 * 调用活动元素处理器：跨流程调用。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class CallActivityElementProcessor
    implements BpmnContainerActivityElementProcessor<BpmnCallActivity> {
  private static final int MAX_CALL_DEPTH = 32;
  private final LogEventWriter writer;
  private final BatchBehavior batchBehavior;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final InputOutputBehavior inputOutputBehavior;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final SequenceFlowBehavior sequenceFlowBehavior;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final IncidentBehavior incidentBehavior;

  public CallActivityElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    inputOutputBehavior = behavior.inputOutputBehavior();
    batchBehavior = behavior.batchBehavior();
    incidentBehavior = behavior.incidentBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    processInstance = repository.processInstanceRepository();
    bpmnResource = repository.bpmnResourceRepository();
    activityInstance = repository.instanceRepository();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.CALL_ACTIVITY;
  }

  @Override
  public Class<BpmnCallActivity> getType() {
    return BpmnCallActivity.class;
  }

  @Override
  public void onActivating(final BpmnCallActivity element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(final BpmnCallActivity element, final ActivityContent activityContext) {
    final ScriptExpression calledElementProcessIdExpression = element.getCalledElementProcessId();
    final Either<String, String> stringStringEither =
        calledElementProcessIdExpression.evaluateString(
            variableBehavior.scriptContext(activityContext));
    if (stringStringEither.isRight()) {
      final String calledElementProcessId = stringStringEither.get();
      final int depth = computeCallDepth(activityContext.getProcessInstanceId());
      if (depth >= MAX_CALL_DEPTH) {
        incidentBehavior.createActivityIncident(
            activityContext,
            ActivityInstanceLifeCycle.ACTIVATED,
            "CallActivity 嵌套调用深度超过上限 " + MAX_CALL_DEPTH + "，疑似循环调用: " + calledElementProcessId);
        return;
      }
      final OrchengBindingType bindingType =
          element.getBindingType() == null ? OrchengBindingType.latest : element.getBindingType();
      final ProcessDefinitionRuntime processDefinition;
      if (bindingType == OrchengBindingType.latest) {
        processDefinition =
            bpmnResource.getRuntime(calledElementProcessId, activityContext.getTenantId(), -1);
      } else if (bindingType == OrchengBindingType.deployment) {
        final ProcessDefinitionRecord processDefinitionRecord =
            bpmnResource.get(activityContext.getProcessDefinitionId());
        processDefinition =
            bpmnResource.getRuntimeByDeployment(
                processDefinitionRecord.getDeploymentId(), calledElementProcessId);
      } else if (bindingType == OrchengBindingType.versionTag) {
        processDefinition =
            findRuntimeByVersionTag(
                calledElementProcessId, activityContext.getTenantId(), element.getVersionTag());
      } else {
        processDefinition = null;
      }
      if (processDefinition == null) {
        // 发布错误事件
        incidentBehavior.createActivityIncident(
            activityContext,
            ActivityInstanceLifeCycle.ACTIVATED,
            "当前绑定类型[" + bindingType.name() + "]未查询到任何流程定义");
        return;
      }
      final BpmnProcess executableProcess = processDefinition.executableProcess();
      final BpmnStartEvent noneStartEvent = executableProcess.getNoneStartEvent();
      if (noneStartEvent == null) {
        incidentBehavior.createActivityIncident(
            activityContext,
            ActivityInstanceLifeCycle.ACTIVATED,
            "被调用流程[" + calledElementProcessId + "]未定义空开始事件");
        return;
      }
      final Either<String, Boolean> either =
          catchEventBehavior.subscribeBoundaryEvent(element.getBoundaryEvents(), activityContext);
      if (either.isLeft()) {
        // 发布错误事件
        incidentBehavior.createActivityIncident(
            activityContext, ActivityInstanceLifeCycle.ACTIVATED, either.getLeft());
        return;
      }
      final ProcessDefinitionRecord processDefinitionRecord = processDefinition.processDefinition();
      final ProcessInstanceRecord processInstanceRecord =
          processInstance.getRecord(activityContext.getProcessInstanceId());
      final long processInstanceId = writer.nextShardKey(activityContext.getProcessInstanceId());
      final ProcessInstanceRecord record =
          new ProcessInstanceRecord()
              .setProcessInstanceId(processInstanceId)
              .setParentProcessInstanceId(activityContext.getProcessInstanceId())
              .setRootProcessInstanceId(activityContext.getRootProcessInstanceId())
              .setReferenceActivityInstanceId(activityContext.getActivityInstanceId())
              .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATING)
              .setBusinessKey(processInstanceRecord.getBusinessKey())
              .setStartUserId(processInstanceRecord.getStartUserId())
              .setStartActivityDefinitionKey(noneStartEvent.getId())
              .setProcessDefinitionId(processDefinitionRecord.getProcessDefinitionId())
              .setProcessDefinitionKey(processDefinitionRecord.getProcessDefinitionKey())
              .setTenantId(processDefinitionRecord.getTenantIdBuffer());

      final boolean propagateAllParentVariablesEnabled = element.isPropagateAllParentVariables();
      if (propagateAllParentVariablesEnabled) {
        final Map<String, Object> variable =
            variableBehavior.getVariable(
                activityContext.getProcessInstanceId(), activityContext.getActivityInstanceId());
        if (!variable.isEmpty()) {
          record.setVariables(variable);
        }
      }
      activityContext.getValue().setCallProcessInstanceId(processInstanceId);
      // 创建流程实例命令
      writer.addCommand(
          record.getProcessInstanceId(),
          ProcessInstanceLifeCycle.ACTIVATING,
          activityContext.getRequestId(),
          record);
    } else {
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, stringStringEither.getLeft());
      return;
    }
    activityInstanceBehavior.onActivated(element, activityContext);
  }

  @Override
  public void onCompleting(final BpmnCallActivity element, final ActivityContent activityContext) {
    catchEventBehavior.unsubscribeEvent(activityContext);
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(final BpmnCallActivity element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());

    // 如果需要响应父级活动实力，则响应父级活动实力处理信息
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
  public void onTerminating(final BpmnCallActivity element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityInstanceBehavior.onTerminating(activityContext);
    final long callProcessInstanceId = value.getCallProcessInstanceId();
    if (callProcessInstanceId > 0) {
      final ProcessInstanceRecord childProcess = processInstance.getRecord(callProcessInstanceId);
      if (childProcess != null
          && childProcess.getState() != ProcessInstanceState.COMPLETED
          && childProcess.getState() != ProcessInstanceState.TERMINATED
          && childProcess.getState() != ProcessInstanceState.CANCELED) {
        batchBehavior.createProcessInstanceDirectTerminatedBatch(
            activityContext, callProcessInstanceId, ActivityInstanceLifeCycle.TERMINATED);
        return;
      }
    }
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(final BpmnCallActivity element, final ActivityContent activityContext) {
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

  private int computeCallDepth(final long processInstanceId) {
    int depth = 0;
    long cursor = processInstanceId;
    final java.util.Set<Long> visited = new java.util.HashSet<>();
    while (cursor > 0 && visited.add(cursor) && depth < MAX_CALL_DEPTH) {
      final ProcessInstanceRecord rec = processInstance.getRecord(cursor);
      if (rec == null || rec.getParentProcessInstanceId() <= 0) {
        break;
      }
      depth++;
      cursor = rec.getParentProcessInstanceId();
    }
    return depth;
  }

  private ProcessDefinitionRuntime findRuntimeByVersionTag(
      final String processDefinitionKey, final String tenantId, final String versionTag) {
    if (versionTag == null || versionTag.isBlank()) {
      return null;
    }
    final long[] bestDefId = {-1L};
    final int[] bestVersion = {-1};
    bpmnResource.whileRecord(
        0L,
        (defId, def) -> {
          if (processDefinitionKey.equals(def.getProcessDefinitionKey())
              && tenantId.equals(def.getTenantId())
              && versionTag.equals(def.getVersionTag())
              && def.getProcessDefinitionVersion() > bestVersion[0]) {
            bestVersion[0] = def.getProcessDefinitionVersion();
            bestDefId[0] = defId;
          }
          return true;
        });
    return bestDefId[0] > 0 ? bpmnResource.getRuntime(bestDefId[0]) : null;
  }
}
