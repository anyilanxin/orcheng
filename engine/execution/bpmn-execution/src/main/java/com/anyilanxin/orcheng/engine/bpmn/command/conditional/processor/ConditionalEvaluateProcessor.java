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
package com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.script.Language;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ImmutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * BPMN 2.0.2 条件事件重评命令处理器。
 *
 * <p>严格遵循：
 *
 * <ul>
 *   <li>先收集拷贝再逐条处理，避免在前缀迭代期间同步删/改列族并覆写复用 buffer；
 *   <li>作用域可见性校验（{@code changedScopeId} 须位于订阅宿主祖先链含自身）；
 *   <li>QLExpress {@code outVarNames()} 相关性剪枝（非空且 {@code changedVarKeys} 非空时生效）；
 *   <li>确定性排序：中断型边界事件与中断型事件子流程优先于非中断/普通等待；
 *   <li>{@code EVENT_BASED_GATEWAY} 条件分支胜出时互斥取消全部兄弟订阅；
 *   <li>{@code EVENT_SUB_PROCESS}（流程级与嵌套子流程级）中断型同步卸载全部兄弟 ESP 订阅，非中断型遵循 D1 边沿翻转语义；
 *   <li>非中断边界按持久化 {@code lastEvaluated} 执行 {@code false → true} 边沿翻转触发。
 * </ul>
 */
public class ConditionalEvaluateProcessor implements LogEventProcessor<ConditionalEvaluateRecord> {
  private final LogEventWriter writer;
  private final ImmutableConditionalEventRepository conditionalRepository;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final IncidentBehavior incidentBehavior;

  public ConditionalEvaluateProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    conditionalRepository = repository.conditionalEventRepository();
    activityInstance = repository.instanceRepository();
    processInstance = repository.processInstanceRepository();
    bpmnResource = repository.bpmnResourceRepository();
    final Behavior behavior = writer.behavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    incidentBehavior = behavior.incidentBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<ConditionalEvaluateRecord> record) {
    final ConditionalEvaluateRecord value = record.getValue();
    final long processInstanceId = value.getProcessInstanceId();
    final long changedScopeId = value.getChangedScopeId();
    final Set<String> changedVarKeys = new HashSet<>(value.getChangedVarKeys());
    final long requestId = record.getRequestId();

    final List<ConditionalSubscriptionRecord> subscriptions = new ArrayList<>();
    conditionalRepository.visitorByProcessInstanceId(
        processInstanceId,
        sub -> {
          final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
          copy.cloneFrom(sub);
          subscriptions.add(copy);
          return true;
        });
    if (subscriptions.isEmpty()) {
      return;
    }
    // 确定性排序：中断型边界事件与中断型事件子流程优先于非中断及普通捕获，确保同真时中断稳定抑制兄弟事件
    subscriptions.sort(
        Comparator.comparingInt(
            sub ->
                (sub.getSubscriptionType() == ConditionalSubscriptionType.BOUNDARY_EVENT
                            || sub.getSubscriptionType()
                                == ConditionalSubscriptionType.EVENT_SUB_PROCESS)
                        && sub.isInterrupting()
                    ? 0
                    : 1));

    final Set<Long> interruptedHosts = new HashSet<>();
    final Set<Long> interruptedEspParents = new HashSet<>();
    final Set<Long> triggeredGateways = new HashSet<>();
    for (final ConditionalSubscriptionRecord sub : subscriptions) {
      final ConditionalSubscriptionType type = sub.getSubscriptionType();
      final long hostId = sub.getActivityInstanceId();
      final boolean isProcessLevelEsp =
          type == ConditionalSubscriptionType.EVENT_SUB_PROCESS && hostId == processInstanceId;

      if (type == ConditionalSubscriptionType.EVENT_SUB_PROCESS
          && interruptedEspParents.contains(hostId)) {
        continue;
      }
      if (type != ConditionalSubscriptionType.EVENT_SUB_PROCESS
          && interruptedHosts.contains(hostId)) {
        continue;
      }
      if (triggeredGateways.contains(hostId)) {
        continue;
      }
      if (conditionalRepository.query(sub.getConditionalSubscriptionId()).isEmpty()) {
        continue;
      }

      if (isProcessLevelEsp) {
        evaluateProcessLevelEventSubProcess(
            sub, changedScopeId, changedVarKeys, requestId, interruptedEspParents);
        continue;
      }

      final ActivityInstanceRecord hostRecord = activityInstance.getRecord(hostId);
      if (hostRecord == null || hostRecord.getState() != ActivityInstanceState.ACTIVE) {
        writer.addEvent(
            sub.getConditionalSubscriptionId(),
            ConditionalSubscriptionLifeCycle.CANCELED,
            requestId,
            sub);
        continue;
      }
      if (!isScopeVisible(hostRecord, changedScopeId, processInstanceId)) {
        continue;
      }

      final ProcessDefinitionRuntime runtime =
          bpmnResource.getRuntime(sub.getProcessDefinitionId());
      final BpmnCatchEventElement element =
          runtime
              .executableProcess()
              .getElementById(sub.getActivityDefinitionKey(), BpmnCatchEventElement.class);
      final ScriptExpression expr =
          element == null ? null : element.resolveCondition(sub.getEventDefinitionIndex());
      if (expr == null) {
        continue;
      }
      if (canPruneByVarNames(expr, changedVarKeys)) {
        continue;
      }

      final ActivityContent hostContent = new ActivityContent(hostRecord, requestId);
      final Either<String, Boolean> evaluated =
          expr.evaluateConditionBoolean(variableBehavior.scriptContext(hostContent));
      if (evaluated.isLeft()) {
        incidentBehavior.createActivityIncident(
            hostContent,
            ActivityInstanceLifeCycle.ACTIVATED,
            "Conditional expression evaluation failed: " + evaluated.getLeft());
        continue;
      }

      final boolean matched = Boolean.TRUE.equals(evaluated.get());
      if (type == ConditionalSubscriptionType.ACTIVITY) {
        if (matched) {
          if (hostRecord.getActivityDefinitionType() == BpmnElementType.EVENT_BASED_GATEWAY) {
            triggeredGateways.add(hostId);
            writer.addEvent(
                sub.getConditionalSubscriptionId(),
                ConditionalSubscriptionLifeCycle.TRIGGERED,
                requestId,
                sub);
            catchEventBehavior.completeEventBasedGatewayBranch(
                hostRecord, sub.getActivityDefinitionKey(), null, requestId);
          } else {
            writer.addEvent(
                sub.getConditionalSubscriptionId(),
                ConditionalSubscriptionLifeCycle.TRIGGERED,
                requestId,
                sub);
            activityInstanceBehavior.toCompleting(hostContent);
          }
        }
      } else if (type == ConditionalSubscriptionType.BOUNDARY_EVENT) {
        if (sub.isInterrupting()) {
          if (matched) {
            interruptedHosts.add(hostId);
            writer.addEvent(
                sub.getConditionalSubscriptionId(),
                ConditionalSubscriptionLifeCycle.TRIGGERED,
                requestId,
                sub);
            catchEventBehavior.triggerBoundaryEvent(hostRecord, element, requestId);
          }
        } else {
          // D1：纯 BPMN 2.0.2 非中断边沿翻转语义（false -> true 触发，true -> false 重置武装，true -> true 跳过）
          final boolean prev = sub.isLastEvaluated();
          if (matched && !prev) {
            sub.setLastEvaluated(true);
            writer.addEvent(
                sub.getConditionalSubscriptionId(),
                ConditionalSubscriptionLifeCycle.UPDATED,
                requestId,
                sub);
            catchEventBehavior.triggerBoundaryEvent(hostRecord, element, requestId);
          } else if (!matched && prev) {
            sub.setLastEvaluated(false);
            writer.addEvent(
                sub.getConditionalSubscriptionId(),
                ConditionalSubscriptionLifeCycle.UPDATED,
                requestId,
                sub);
          }
        }
      } else if (type == ConditionalSubscriptionType.EVENT_SUB_PROCESS
          && element instanceof final BpmnStartEvent startEvent) {
        handleEventSubProcessMatch(
            sub, hostId, hostContent, startEvent, matched, requestId, interruptedEspParents);
      }
    }
  }

  private void evaluateProcessLevelEventSubProcess(
      final ConditionalSubscriptionRecord sub,
      final long changedScopeId,
      final Set<String> changedVarKeys,
      final long requestId,
      final Set<Long> interruptedEspParents) {
    final long processInstanceId = sub.getProcessInstanceId();
    final ProcessInstanceRecord piRecord = processInstance.getRecord(processInstanceId);
    if (isProcessUnavailable(piRecord)) {
      writer.addEvent(
          sub.getConditionalSubscriptionId(),
          ConditionalSubscriptionLifeCycle.CANCELED,
          requestId,
          sub);
      return;
    }
    if (changedScopeId > 0 && changedScopeId != processInstanceId) {
      return;
    }
    final ProcessDefinitionRuntime runtime = bpmnResource.getRuntime(sub.getProcessDefinitionId());
    final BpmnStartEvent startEvent =
        runtime
            .executableProcess()
            .getElementById(sub.getActivityDefinitionKey(), BpmnStartEvent.class);
    final ScriptExpression expr =
        startEvent == null ? null : startEvent.resolveCondition(sub.getEventDefinitionIndex());
    if (expr == null) {
      return;
    }
    if (canPruneByVarNames(expr, changedVarKeys)) {
      return;
    }
    final ActivityInstanceRecord processScope =
        new ActivityInstanceRecord()
            .setActivityInstanceId(processInstanceId)
            .setProcessInstanceId(processInstanceId)
            .setRootProcessInstanceId(piRecord.getRootProcessInstanceId())
            .setProcessDefinitionId(piRecord.getProcessDefinitionId())
            .setProcessDefinitionKey(piRecord.getProcessDefinitionKeyBuffer())
            .setTenantId(piRecord.getTenantIdBuffer());
    final ActivityContent processContent = new ActivityContent(processScope, requestId);
    final Either<String, Boolean> evaluated =
        expr.evaluateConditionBoolean(variableBehavior.scriptContext(processContent));
    if (evaluated.isLeft()) {
      incidentBehavior.createProcessInstanceIncident(
          piRecord,
          ProcessInstanceLifeCycle.ACTIVATED,
          "Conditional expression evaluation failed: " + evaluated.getLeft(),
          requestId);
      return;
    }
    handleEventSubProcessMatch(
        sub,
        processInstanceId,
        processContent,
        startEvent,
        Boolean.TRUE.equals(evaluated.get()),
        requestId,
        interruptedEspParents);
  }

  private void handleEventSubProcessMatch(
      final ConditionalSubscriptionRecord sub,
      final long parentId,
      final ActivityContent parentContent,
      final BpmnStartEvent startEvent,
      final boolean matched,
      final long requestId,
      final Set<Long> interruptedEspParents) {
    if (sub.isInterrupting()) {
      if (matched) {
        interruptedEspParents.add(parentId);
        writer.addEvent(
            sub.getConditionalSubscriptionId(),
            ConditionalSubscriptionLifeCycle.TRIGGERED,
            requestId,
            sub);
        // 同步卸载同父容器下全部兄弟事件子流程订阅（含 Message/Signal/Conditional），防同批互杀
        catchEventBehavior.unsubscribeEventSubProcesses(parentId, requestId);
        catchEventBehavior.triggerEventSubProcess(parentContent, startEvent);
      }
      return;
    }
    // 非中断型事件子流程严格遵循 D1 false -> true 边沿翻转语义
    final boolean prev = sub.isLastEvaluated();
    if (matched && !prev) {
      sub.setLastEvaluated(true);
      writer.addEvent(
          sub.getConditionalSubscriptionId(),
          ConditionalSubscriptionLifeCycle.UPDATED,
          requestId,
          sub);
      catchEventBehavior.triggerEventSubProcess(parentContent, startEvent);
    } else if (!matched && prev) {
      sub.setLastEvaluated(false);
      writer.addEvent(
          sub.getConditionalSubscriptionId(),
          ConditionalSubscriptionLifeCycle.UPDATED,
          requestId,
          sub);
    }
  }

  private static boolean isProcessUnavailable(final ProcessInstanceRecord record) {
    if (record == null) {
      return true;
    }
    final ProcessInstanceState state = record.getState();
    if (state == ProcessInstanceState.COMPLETED
        || state == ProcessInstanceState.CANCEL
        || state == ProcessInstanceState.CANCELED
        || state == ProcessInstanceState.TERMINATING
        || state == ProcessInstanceState.TERMINATED) {
      return true;
    }
    final ProcessInstanceLifeCycle lifeCycle = record.getLifeCycle();
    return lifeCycle == ProcessInstanceLifeCycle.COMPLETING
        || lifeCycle == ProcessInstanceLifeCycle.COMPLETED
        || lifeCycle == ProcessInstanceLifeCycle.CANCEL
        || lifeCycle == ProcessInstanceLifeCycle.CANCELED
        || lifeCycle == ProcessInstanceLifeCycle.TERMINATING
        || lifeCycle == ProcessInstanceLifeCycle.TERMINATED;
  }

  private boolean canPruneByVarNames(
      final ScriptExpression expr, final Set<String> changedVarKeys) {
    if (changedVarKeys.isEmpty() || expr.getLanguage() != Language.QL_EXPRESS) {
      return false;
    }
    final Set<String> outVarNames = expr.outVarNames();
    return outVarNames != null
        && !outVarNames.isEmpty()
        && Collections.disjoint(outVarNames, changedVarKeys);
  }

  private boolean isScopeVisible(
      final ActivityInstanceRecord hostRecord,
      final long changedScopeId,
      final long processInstanceId) {
    if (changedScopeId <= 0) {
      return true;
    }
    if (changedScopeId == hostRecord.getActivityInstanceId()
        || changedScopeId == processInstanceId) {
      return true;
    }
    final Set<Long> visited = new HashSet<>();
    long cursor = hostRecord.getParentActivityInstanceId();
    while (cursor > 0 && cursor != processInstanceId && visited.add(cursor)) {
      if (cursor == changedScopeId) {
        return true;
      }
      final ActivityInstanceRecord parent = activityInstance.getRecord(cursor);
      if (parent == null) {
        break;
      }
      cursor = parent.getParentActivityInstanceId();
    }
    return false;
  }

  @Override
  public ValueType valueType() {
    return ValueType.CONDITIONAL_EVALUATE;
  }

  @Override
  public ValueLifeCycle[] valueLifeCycles() {
    return new ValueLifeCycle[] {ConditionalEvaluateLifeCycle.EVALUATE};
  }
}
