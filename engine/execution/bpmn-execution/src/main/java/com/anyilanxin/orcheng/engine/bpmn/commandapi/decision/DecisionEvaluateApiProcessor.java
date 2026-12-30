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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.decision;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessorSingleState;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluationAuditSupport.BoundedJson;
import com.anyilanxin.orcheng.engine.dmn.DmnEngine;
import com.anyilanxin.orcheng.engine.dmn.DmnEvaluationOutcome;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEngineException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision.CommandApiDecisionValueLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import java.util.Map;

/**
 * 独立决策评估 API 处理器（持久化审计型）：定位决策定义 → 调 {@link DmnEngine#evaluateDecisionWithTrace} → 同事务落盘 {@code
 * DecisionEvaluation} 审计事件并回写 {@link DecisionEvaluateResponseRecord}。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class DecisionEvaluateApiProcessor
    implements LogEventProcessorSingleState<DecisionEvaluateRequestRecord> {
  private static final long NO_ID = -1L;

  private final LogEventWriter writer;
  private final ImmutableDmnResourceRepository dmnResource;
  private final DmnEngine dmnEngine;
  private final AuthorizationHandler authorizationHandler;

  public DecisionEvaluateApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.dmnResource = writer.getRepository().dmnResourceRepository();
    this.dmnEngine = writer.getDmnEngine();
    this.authorizationHandler = new AuthorizationHandler(writer);
  }

  @Override
  public void processRecord(final BusinessLogRecord<DecisionEvaluateRequestRecord> record) {
    final long requestId = record.getRequestId();
    final DecisionEvaluateRequestRecord request = record.getValue();
    final String tenantId = request.getTenantId();
    try {
      authorizationHandler.checkTenantMatch(tenantId, "评估决策");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(requestId, AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }

    final DecisionDefinitionRecord decisionDef = resolveDecision(request, tenantId);
    if (decisionDef == null) {
      writer.adErrorResponse(requestId, -1, describeNotFound(request));
      return;
    }

    final DmnDecisionRequirementsGraph drg =
        dmnResource.getRuntime(decisionDef.getDecisionRequirementDefinitionId());
    if (drg == null) {
      writer.adErrorResponse(
          requestId,
          -1,
          "DMN DRG runtime not found for id=" + decisionDef.getDecisionRequirementDefinitionId());
      return;
    }

    final Map<String, Object> variables = request.getVariables();
    final long evaluationId = writer.nextKey(writer.getShardId());
    try {
      final DmnEvaluationOutcome outcome =
          dmnEngine.evaluateDecisionWithTrace(
              drg, decisionDef.getDecisionDefinitionKey(), variables);
      final String outputJson =
          DecisionEvaluationAuditSupport.serializeOutputOrThrow(
              outcome.convertedResult(), decisionDef.getDecisionDefinitionKey());
      final BoundedJson traceJson =
          DecisionEvaluationAuditSupport.serializeTraceBounded(
              outcome.evaluatedDecisions(), outcome.traceTruncated());

      DecisionEvaluationAuditSupport.emitEvaluated(
          writer,
          evaluationId,
          requestId,
          decisionDef,
          outputJson,
          traceJson,
          NO_ID,
          NO_ID,
          NO_ID,
          "",
          "",
          tenantId);

      final DecisionEvaluateResponseRecord response =
          baseResponse(evaluationId, decisionDef)
              .setDecisionOutputJson(outputJson)
              .setEvaluatedDecisionsJson(traceJson.json())
              .setTraceTruncated(traceJson.truncated());
      writer.adResponse(CommandApiDecisionValueLifeCycle.EVALUATE_RESPONSE, requestId, response);
    } catch (final DmnEngineException e) {
      final String failedKey =
          (e instanceof final DmnEvaluationException ev && ev.getFailedDecisionKey() != null)
              ? ev.getFailedDecisionKey()
              : decisionDef.getDecisionDefinitionKey();
      final String truncatedMsg =
          DecisionEvaluationAuditSupport.truncateFailureMessage(e.getMessage());
      DecisionEvaluationAuditSupport.emitFailed(
          writer,
          evaluationId,
          requestId,
          decisionDef,
          decisionDef.getDecisionDefinitionKey(),
          failedKey,
          truncatedMsg,
          NO_ID,
          NO_ID,
          NO_ID,
          "",
          "",
          tenantId);

      final DecisionEvaluateResponseRecord response =
          baseResponse(evaluationId, decisionDef)
              .setDecisionOutputJson("")
              .setEvaluatedDecisionsJson("[]")
              .setTraceTruncated(false)
              .setFailedDecisionKey(failedKey)
              .setFailureMessage(truncatedMsg);
      writer.adResponse(CommandApiDecisionValueLifeCycle.EVALUATE_RESPONSE, requestId, response);
    }
  }

  private DecisionDefinitionRecord resolveDecision(
      final DecisionEvaluateRequestRecord request, final String tenantId) {
    if (request.getDecisionDefinitionId() > 0) {
      final DecisionDefinitionRecord def =
          dmnResource.getDecision(request.getDecisionDefinitionId());
      return (def != null && tenantId.equals(def.getTenantId())) ? def : null;
    }
    final String key = request.getDecisionDefinitionKey();
    if (key == null || key.isBlank()) {
      return null;
    }
    if (request.getVersion() > 0) {
      return dmnResource.getDecisionByKeyAndVersion(tenantId, key, request.getVersion());
    }
    final String versionTag = request.getVersionTag();
    if (versionTag != null && !versionTag.isBlank()) {
      return dmnResource.getDecisionByKeyAndVersionTag(tenantId, key, versionTag);
    }
    return dmnResource.getLatestDecisionByKey(tenantId, key);
  }

  private static String describeNotFound(final DecisionEvaluateRequestRecord request) {
    if (request.getDecisionDefinitionId() > 0) {
      return "Decision definition not found for id=" + request.getDecisionDefinitionId();
    }
    final String key = request.getDecisionDefinitionKey();
    if (key == null || key.isBlank()) {
      return "Either decisionDefinitionId or decisionDefinitionKey is required";
    }
    return "Decision definition not found for key="
        + key
        + ", version="
        + request.getVersion()
        + ", versionTag="
        + request.getVersionTag();
  }

  private static DecisionEvaluateResponseRecord baseResponse(
      final long evaluationId, final DecisionDefinitionRecord decisionDef) {
    return new DecisionEvaluateResponseRecord()
        .setDecisionEvaluationId(evaluationId)
        .setDecisionDefinitionId(decisionDef.getDecisionDefinitionId())
        .setDecisionDefinitionKey(decisionDef.getDecisionDefinitionKeyBuffer())
        .setDecisionDefinitionName(decisionDef.getDecisionDefinitionNameBuffer())
        .setDecisionDefinitionVersion(decisionDef.getDecisionDefinitionVersion())
        .setDecisionRequirementDefinitionId(decisionDef.getDecisionRequirementDefinitionId())
        .setDecisionRequirementDefinitionKey(
            decisionDef.getDecisionRequirementDefinitionKeyBuffer());
  }

  @Override
  public ValueType valueType() {
    return ValueType.DECISION_EVALUATION_API;
  }

  @Override
  public CommandApiDecisionValueLifeCycle valueLifeCycle() {
    return CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST;
  }
}
