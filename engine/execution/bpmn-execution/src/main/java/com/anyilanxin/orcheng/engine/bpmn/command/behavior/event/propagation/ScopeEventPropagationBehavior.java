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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnFlowElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import java.util.List;
import org.agrona.DirectBuffer;

/**
 * 作用域事件冒泡传播行为（Chain of Responsibility + Template Method）：
 *
 * <p>统一处理 Error 与 Escalation 的冒泡查找：
 *
 * <ol>
 *   <li>当抛出点本身是宿主活动（如 Job {@code ThrowError}）时，先查宿主自身边界事件；
 *   <li>逐层向上遍历父容器（优先检查容器内事件子流程，其次检查容器自身边界事件，跳过刚冒泡离开的事件子流程避免自递归）；
 *   <li>到达子流程实例根部且存在 {@code referenceActivityInstanceId}（{@code CallActivity}）时，跨流程实例跃迁至父流程的 {@code
 *       CallActivity} 继续查找；
 *   <li>同一层、同一类处理器内，<strong>精确码匹配恒优先于 catch-all 空码</strong>。
 * </ol>
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class ScopeEventPropagationBehavior {
  private final LogEventWriter writer;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final VariableBehavior variableBehavior;
  private final IncidentBehavior incidentBehavior;

  public ScopeEventPropagationBehavior(
      final LogEventWriter writer,
      final VariableBehavior variableBehavior,
      final IncidentBehavior incidentBehavior) {
    this.writer = writer;
    this.variableBehavior = variableBehavior;
    this.incidentBehavior = incidentBehavior;
    final ImmutableBusinessRepository repository = writer.getRepository();
    this.activityInstance = repository.instanceRepository();
    this.processInstance = repository.processInstanceRepository();
    this.bpmnResource = repository.bpmnResourceRepository();
  }

  /**
   * 从抛出源开始沿作用域链向上传播 Error 或 Escalation 事件。
   *
   * @param policy 传播策略（{@link ErrorPropagationPolicy} / {@link EscalationPropagationPolicy}）
   * @param sourceContext 抛出节点（EndEvent / IntermediateThrowEvent / ServiceTask）活动上下文
   * @param code 错误码或升级码
   * @param message 可选说明信息（用于未捕获 Incident 消息）
   * @param variablesBuffer 可选载荷变量（写入命中的边界事件或事件子流程局部作用域）
   * @param checkSourceBoundaryFirst {@code true} 表示先检查 {@code sourceContext} 自身挂载的边界事件（Job 场景）
   */
  public PropagationOutcome propagate(
      final PropagationPolicy policy,
      final ActivityContent sourceContext,
      final String code,
      final String message,
      final DirectBuffer variablesBuffer,
      final boolean checkSourceBoundaryFirst) {
    final ActivityInstanceRecord sourceRecord = sourceContext.getValue();
    final long requestId = sourceContext.getRequestId();

    if (checkSourceBoundaryFirst) {
      final ProcessDefinitionRuntime sourceRuntime =
          bpmnResource.getRuntime(sourceRecord.getProcessDefinitionId());
      final BpmnFlowElement sourceElement =
          sourceRuntime
              .executableProcess()
              .getElementById(sourceRecord.getActivityDefinitionKey(), BpmnFlowElement.class);
      if (sourceElement instanceof final BpmnActivity sourceActivity) {
        final BpmnBoundaryEvent matchedBoundary =
            findMatchingCatch(sourceActivity.getBoundaryEvents(), policy, code);
        if (matchedBoundary != null) {
          return triggerBoundaryEvent(sourceRecord, matchedBoundary, variablesBuffer, requestId);
        }
      }
    }

    long currentProcessInstanceId = sourceRecord.getProcessInstanceId();
    long currentProcessDefinitionId = sourceRecord.getProcessDefinitionId();
    long currentScopeId = sourceRecord.getParentActivityInstanceId();
    String excludedEventSubProcessDefKey =
        sourceRecord.getActivityDefinitionType() == BpmnElementType.EVENT_SUB_PROCESS
            ? sourceRecord.getActivityDefinitionKey()
            : null;

    while (true) {
      final ProcessDefinitionRuntime runtime = bpmnResource.getRuntime(currentProcessDefinitionId);
      final BpmnProcess executableProcess = runtime.executableProcess();

      if (currentScopeId == currentProcessInstanceId) {
        final BpmnStartEvent matchedEsp =
            findMatchingEventSubProcessStart(
                executableProcess.getEventSubprocesses(),
                policy,
                code,
                excludedEventSubProcessDefKey);
        if (matchedEsp != null) {
          final ProcessInstanceRecord procRecord =
              processInstance.getRecord(currentProcessInstanceId);
          return triggerEventSubProcessOnProcess(
              procRecord, matchedEsp, variablesBuffer, requestId);
        }
        // 跨 CallActivity 向父流程实例冒泡
        final ProcessInstanceRecord procRecord =
            processInstance.getRecord(currentProcessInstanceId);
        if (procRecord == null || procRecord.getReferenceActivityInstanceId() <= 0) {
          break;
        }
        final ActivityInstanceRecord callActivityRecord =
            activityInstance.getRecord(procRecord.getReferenceActivityInstanceId());
        if (callActivityRecord == null
            || callActivityRecord.getState() != ActivityInstanceState.ACTIVE) {
          break;
        }
        final ProcessDefinitionRuntime parentRuntime =
            bpmnResource.getRuntime(callActivityRecord.getProcessDefinitionId());
        final BpmnActivity callActivityElement =
            parentRuntime
                .executableProcess()
                .getElementById(callActivityRecord.getActivityDefinitionKey(), BpmnActivity.class);
        final BpmnBoundaryEvent matchedCallBoundary =
            findMatchingCatch(callActivityElement.getBoundaryEvents(), policy, code);
        if (matchedCallBoundary != null) {
          return triggerBoundaryEvent(
              callActivityRecord, matchedCallBoundary, variablesBuffer, requestId);
        }
        currentProcessInstanceId = callActivityRecord.getProcessInstanceId();
        currentProcessDefinitionId = callActivityRecord.getProcessDefinitionId();
        currentScopeId = callActivityRecord.getParentActivityInstanceId();
        excludedEventSubProcessDefKey = null;
        continue;
      }

      final ActivityInstanceRecord scopeRecord = activityInstance.getRecord(currentScopeId);
      if (scopeRecord == null || scopeRecord.getState() != ActivityInstanceState.ACTIVE) {
        break;
      }
      final BpmnFlowElement scopeElement =
          scopeRecord.getActivityDefinitionType() == BpmnElementType.MULTI_INSTANCE_BODY
              ? executableProcess.getElementById(
                  scopeRecord.getActivityDefinitionKey(),
                  com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMultiInstanceBody.class)
              : executableProcess.getElementById(
                  scopeRecord.getActivityDefinitionKey(), BpmnFlowElement.class);
      if (scopeElement instanceof final BpmnContainer container) {
        final BpmnStartEvent matchedEsp =
            findMatchingEventSubProcessStart(
                container.getEventSubprocesses(), policy, code, excludedEventSubProcessDefKey);
        if (matchedEsp != null) {
          return triggerEventSubProcessOnContainer(
              scopeRecord, executableProcess, matchedEsp, variablesBuffer, requestId);
        }
      }
      if (scopeElement instanceof final BpmnActivity scopeActivity) {
        final BpmnBoundaryEvent matchedBoundary =
            findMatchingCatch(scopeActivity.getBoundaryEvents(), policy, code);
        if (matchedBoundary != null) {
          return triggerBoundaryEvent(scopeRecord, matchedBoundary, variablesBuffer, requestId);
        }
      }
      excludedEventSubProcessDefKey =
          scopeRecord.getActivityDefinitionType() == BpmnElementType.EVENT_SUB_PROCESS
              ? scopeRecord.getActivityDefinitionKey()
              : null;
      currentScopeId = scopeRecord.getParentActivityInstanceId();
    }

    return policy.onUnhandled(incidentBehavior, sourceContext, code, message);
  }

  private <T extends BpmnCatchEventElement> T findMatchingCatch(
      final List<T> candidates, final PropagationPolicy policy, final String thrownCode) {
    if (candidates == null || candidates.isEmpty()) {
      return null;
    }
    T catchAll = null;
    for (final T candidate : candidates) {
      if (!matchesEventType(candidate, policy.eventType())) {
        continue;
      }
      final String catchCode = policy.catchCodeOf(candidate);
      if (isExactMatch(thrownCode, catchCode)) {
        return candidate;
      }
      if (isCatchAll(catchCode) && catchAll == null) {
        catchAll = candidate;
      }
    }
    return catchAll;
  }

  private BpmnStartEvent findMatchingEventSubProcessStart(
      final List<BpmnContainer> eventSubProcesses,
      final PropagationPolicy policy,
      final String thrownCode,
      final String excludedEventSubProcessDefKey) {
    if (eventSubProcesses == null || eventSubProcesses.isEmpty()) {
      return null;
    }
    BpmnStartEvent catchAll = null;
    for (final BpmnContainer esp : eventSubProcesses) {
      if (excludedEventSubProcessDefKey != null
          && excludedEventSubProcessDefKey.equals(esp.getId())) {
        continue;
      }
      if (esp.getStartEvents().isEmpty()) {
        continue;
      }
      final BpmnStartEvent startEvent = esp.getStartEvents().getFirst();
      if (!matchesEventType(startEvent, policy.eventType())) {
        continue;
      }
      final String catchCode = policy.catchCodeOf(startEvent);
      if (isExactMatch(thrownCode, catchCode)) {
        return startEvent;
      }
      if (isCatchAll(catchCode) && catchAll == null) {
        catchAll = startEvent;
      }
    }
    return catchAll;
  }

  private static boolean matchesEventType(
      final BpmnCatchEventElement element, final BpmnEventType eventType) {
    return element.getEventType() == eventType;
  }

  private static boolean isExactMatch(final String thrownCode, final String catchCode) {
    return thrownCode != null
        && !thrownCode.isEmpty()
        && catchCode != null
        && !catchCode.isEmpty()
        && thrownCode.equals(catchCode);
  }

  private static boolean isCatchAll(final String catchCode) {
    return catchCode == null || catchCode.isEmpty();
  }

  private PropagationOutcome triggerBoundaryEvent(
      final ActivityInstanceRecord hostRecord,
      final BpmnBoundaryEvent boundaryEvent,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    final ActivityInstanceRecord record = hostRecord.copyBase();
    record
        .setActivityInstanceId(writer.nextShardKey(hostRecord.getProcessInstanceId()))
        .setParentActivityInstanceId(hostRecord.getParentActivityInstanceId())
        .setStartActivityInstanceId(hostRecord.getActivityInstanceId())
        .setStartActivityDefinitionKey(hostRecord.getActivityDefinitionKey())
        .setActivityDefinitionKey(boundaryEvent.getId())
        .setActivityDefinitionName(boundaryEvent.getName())
        .setActivityDefinitionType(boundaryEvent.getElementType())
        .setSequenceCounter(processInstance.getSequenceCounter(hostRecord.getProcessInstanceId()));
    if (hasVariables(variablesBuffer)) {
      variableBehavior.variableUpdate(requestId, record, variablesBuffer);
    }
    writer.addCommand(
        record.getActivityInstanceId(), ActivityInstanceLifeCycle.ACTIVATING, requestId, record);
    return boundaryEvent.isInterrupting()
        ? PropagationOutcome.CAUGHT_INTERRUPTING
        : PropagationOutcome.CAUGHT_NON_INTERRUPTING;
  }

  private PropagationOutcome triggerEventSubProcessOnContainer(
      final ActivityInstanceRecord parentScopeRecord,
      final BpmnProcess executableProcess,
      final BpmnStartEvent startEvent,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    final BpmnContainer esp =
        executableProcess.getElementById(startEvent.getEventSubProcessId(), BpmnContainer.class);
    final long processInstanceId = parentScopeRecord.getProcessInstanceId();
    final long parentId = parentScopeRecord.getActivityInstanceId();
    final ActivityInstanceRecord espRecord = parentScopeRecord.copyBase();
    espRecord
        .setActivityInstanceId(writer.nextShardKey(processInstanceId))
        .setParentActivityInstanceId(parentId)
        .setStartActivityInstanceId(parentId)
        .setStartActivityDefinitionKey(startEvent.getId())
        .setActivityDefinitionKey(esp.getId())
        .setActivityDefinitionName(esp.getName())
        .setActivityDefinitionType(BpmnElementType.EVENT_SUB_PROCESS)
        .setSequenceCounter(processInstance.getSequenceCounter(processInstanceId));
    if (hasVariables(variablesBuffer)) {
      variableBehavior.variableUpdate(requestId, espRecord, variablesBuffer);
    }
    writer.addCommand(
        espRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        requestId,
        espRecord);
    return startEvent.isInterrupting()
        ? PropagationOutcome.CAUGHT_INTERRUPTING
        : PropagationOutcome.CAUGHT_NON_INTERRUPTING;
  }

  private PropagationOutcome triggerEventSubProcessOnProcess(
      final ProcessInstanceRecord procRecord,
      final BpmnStartEvent startEvent,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    final ProcessDefinitionRuntime runtime =
        bpmnResource.getRuntime(procRecord.getProcessDefinitionId());
    final BpmnContainer esp =
        runtime
            .executableProcess()
            .getElementById(startEvent.getEventSubProcessId(), BpmnContainer.class);
    final long processInstanceId = procRecord.getProcessInstanceId();
    final ActivityInstanceRecord espRecord =
        new ActivityInstanceRecord()
            .setActivityInstanceId(writer.nextShardKey(processInstanceId))
            .setProcessInstanceId(processInstanceId)
            .setRootProcessInstanceId(procRecord.getRootProcessInstanceId())
            .setProcessDefinitionId(procRecord.getProcessDefinitionId())
            .setProcessDefinitionKey(procRecord.getProcessDefinitionKeyBuffer())
            .setTenantId(procRecord.getTenantIdBuffer())
            .setParentActivityInstanceId(processInstanceId)
            .setStartActivityInstanceId(processInstanceId)
            .setStartActivityDefinitionKey(startEvent.getId())
            .setActivityDefinitionKey(esp.getId())
            .setActivityDefinitionName(esp.getName())
            .setActivityDefinitionType(BpmnElementType.EVENT_SUB_PROCESS)
            .setSequenceCounter(processInstance.getSequenceCounter(processInstanceId));
    if (hasVariables(variablesBuffer)) {
      variableBehavior.variableUpdate(requestId, espRecord, variablesBuffer);
    }
    writer.addCommand(
        espRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        requestId,
        espRecord);
    return startEvent.isInterrupting()
        ? PropagationOutcome.CAUGHT_INTERRUPTING
        : PropagationOutcome.CAUGHT_NON_INTERRUPTING;
  }

  private static boolean hasVariables(final DirectBuffer variablesBuffer) {
    return variablesBuffer != null && variablesBuffer.capacity() > 0;
  }
}
