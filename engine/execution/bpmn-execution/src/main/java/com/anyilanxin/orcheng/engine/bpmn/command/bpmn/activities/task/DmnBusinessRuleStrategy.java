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

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengBindingType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBusinessRuleTask;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluationAuditSupport;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluationAuditSupport.BoundedJson;
import com.anyilanxin.orcheng.engine.dmn.DmnEngine;
import com.anyilanxin.orcheng.engine.dmn.DmnEvaluationOutcome;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.Collections;
import java.util.Map;

/**
 * DMN 业务规则任务执行策略：按 bindingType 解析决策、有界求值、写回 resultVariable 并落盘审计事件； 任何解析或求值失败均挂 Incident（无静默兜底）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class DmnBusinessRuleStrategy implements BusinessRuleTaskStrategy {
  private final LogEventWriter writer;
  private final DmnEngine dmnEngine;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final IncidentBehavior incidentBehavior;
  private final VariableBehavior variableBehavior;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final ImmutableDmnResourceRepository dmnResource;

  DmnBusinessRuleStrategy(final LogEventWriter writer) {
    this.writer = writer;
    this.dmnEngine = writer.getDmnEngine();
    final Behavior behavior = writer.behavior();
    this.activityInstanceBehavior = behavior.activityInstanceBehavior();
    this.catchEventBehavior = behavior.catchEvent();
    this.incidentBehavior = behavior.incidentBehavior();
    this.variableBehavior = behavior.variableBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    this.bpmnResource = repository.bpmnResourceRepository();
    this.dmnResource = repository.dmnResourceRepository();
  }

  @Override
  public void execute(final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    final Either<String, Boolean> boundary =
        catchEventBehavior.subscribeBoundaryEvent(element.getBoundaryEvents(), activityContext);
    if (boundary.isLeft()) {
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, boundary.getLeft());
      return;
    }
    activityInstanceBehavior.onActivated(element, activityContext);

    final Either<String, String> decisionIdResult =
        element.getDecisionId().evaluateString(variableBehavior.scriptContext(activityContext));
    if (decisionIdResult.isLeft()) {
      failWithAudit(
          activityContext,
          null,
          element.getDecisionId().getSourceText(),
          null,
          "Failed to evaluate decisionId expression: " + decisionIdResult.getLeft());
      return;
    }
    final String decisionKey = decisionIdResult.get();
    if (decisionKey == null || decisionKey.isBlank()) {
      failWithAudit(
          activityContext,
          null,
          "",
          null,
          "Evaluated decisionId is blank for BusinessRuleTask: " + element.getId());
      return;
    }

    final DecisionDefinitionRecord decisionDef;
    try {
      decisionDef = resolveDecisionDefinition(element, activityContext, decisionKey);
    } catch (final RuntimeException e) {
      failWithAudit(activityContext, null, decisionKey, decisionKey, e.getMessage());
      return;
    }
    if (decisionDef == null) {
      failWithAudit(
          activityContext,
          null,
          decisionKey,
          decisionKey,
          "Decision definition not found for key="
              + decisionKey
              + ", bindingType="
              + element.getBindingType());
      return;
    }

    final DmnDecisionRequirementsGraph drg =
        dmnResource.getRuntime(decisionDef.getDecisionRequirementDefinitionId());
    if (drg == null) {
      failWithAudit(
          activityContext,
          decisionDef,
          decisionKey,
          decisionKey,
          "DMN DRG runtime not found for id=" + decisionDef.getDecisionRequirementDefinitionId());
      return;
    }

    final Map<String, Object> variables =
        variableBehavior.getVariable(
            activityContext.getProcessInstanceId(), activityContext.getActivityInstanceId());
    final DmnEvaluationOutcome outcome;
    final String outputJson;
    final BoundedJson traceJson;
    try {
      outcome =
          dmnEngine.evaluateDecisionWithTrace(
              drg, decisionDef.getDecisionDefinitionKey(), variables);
      outputJson =
          DecisionEvaluationAuditSupport.serializeOutputOrThrow(
              outcome.convertedResult(), decisionDef.getDecisionDefinitionKey());
      traceJson =
          DecisionEvaluationAuditSupport.serializeTraceBounded(
              outcome.evaluatedDecisions(), outcome.traceTruncated());
    } catch (final DmnEvaluationException e) {
      final String failedKey =
          e.getFailedDecisionKey() != null
              ? e.getFailedDecisionKey()
              : decisionDef.getDecisionDefinitionKey();
      failWithAudit(activityContext, decisionDef, decisionKey, failedKey, e.getMessage());
      return;
    } catch (final RuntimeException e) {
      failWithAudit(
          activityContext,
          decisionDef,
          decisionKey,
          decisionDef.getDecisionDefinitionKey(),
          e.getMessage());
      return;
    }

    final long evaluationId = writer.nextShardKey(activityContext.getActivityInstanceId());
    DecisionEvaluationAuditSupport.emitEvaluated(
        writer,
        evaluationId,
        activityContext.getRequestId(),
        decisionDef,
        outputJson,
        traceJson,
        activityContext.getProcessInstanceId(),
        activityContext.getActivityInstanceId(),
        activityContext.getProcessDefinitionId(),
        activityContext.getProcessDefinitionKey(),
        activityContext.getActivityDefinitionKey(),
        activityContext.getTenantId());

    final String resultVariable = element.getResultVariable();
    if (resultVariable != null && !resultVariable.isBlank()) {
      // 允许决策输出为 null，singletonMap 保留显式 null 值
      variableBehavior.variableUpdate(
          activityContext, Collections.singletonMap(resultVariable, outcome.convertedResult()));
    }
    activityInstanceBehavior.toCompleting(activityContext);
  }

  private DecisionDefinitionRecord resolveDecisionDefinition(
      final BpmnBusinessRuleTask element,
      final ActivityContent activityContext,
      final String decisionKey) {
    final OrchengBindingType bindingType = element.getBindingType();
    if (bindingType == null) {
      throw new IllegalStateException(
          "BusinessRuleTask[" + element.getId() + "] missing orcheng:calledDecision bindingType");
    }
    final String tenantId = activityContext.getTenantId();
    return switch (bindingType) {
      case latest -> dmnResource.getLatestDecisionByKey(tenantId, decisionKey);
      case deployment -> {
        final ProcessDefinitionRecord processDef =
            bpmnResource.get(activityContext.getProcessDefinitionId());
        if (processDef == null) {
          throw new IllegalStateException(
              "Process definition not found for id=" + activityContext.getProcessDefinitionId());
        }
        yield dmnResource.getDecisionByDeploymentAndKey(processDef.getDeploymentId(), decisionKey);
      }
      case versionTag -> {
        final String versionTag = element.getVersionTag();
        if (versionTag == null || versionTag.isBlank()) {
          throw new IllegalStateException(
              "BusinessRuleTask["
                  + element.getId()
                  + "] bindingType=versionTag requires non-blank versionTag");
        }
        yield dmnResource.getDecisionByKeyAndVersionTag(tenantId, decisionKey, versionTag);
      }
    };
  }

  private void failWithAudit(
      final ActivityContent activityContext,
      final DecisionDefinitionRecord decisionDef,
      final String fallbackDecisionKey,
      final String failedDecisionKey,
      final String message) {
    // 保留边界事件订阅，使挂 Incident 期间边界定时器/消息/信号仍可触发中断（重入订阅已幂等保护）
    final long evaluationId = writer.nextShardKey(activityContext.getActivityInstanceId());
    final String truncatedMsg = DecisionEvaluationAuditSupport.truncateFailureMessage(message);
    DecisionEvaluationAuditSupport.emitFailed(
        writer,
        evaluationId,
        activityContext.getRequestId(),
        decisionDef,
        fallbackDecisionKey,
        failedDecisionKey,
        truncatedMsg,
        activityContext.getProcessInstanceId(),
        activityContext.getActivityInstanceId(),
        activityContext.getProcessDefinitionId(),
        activityContext.getProcessDefinitionKey(),
        activityContext.getActivityDefinitionKey(),
        activityContext.getTenantId());
    incidentBehavior.createActivityIncident(
        activityContext, ActivityInstanceLifeCycle.ACTIVATED, truncatedMsg);
  }
}
