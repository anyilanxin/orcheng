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

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.dmn.EvaluatedDecisionTrace;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.decision.DecisionEvaluationRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationRecordValue;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.ObjectMapper;

/**
 * DMN 决策评估审计支持：统一执行有界 JSON 序列化（输出 1 MB 拒写、跟踪 256 KB 截断、错误消息 4096 截断）与 {@link
 * DecisionEvaluationLifeCycle} 事件落盘。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class DecisionEvaluationAuditSupport {
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private DecisionEvaluationAuditSupport() {}

  /** 有界跟踪序列化结果。 */
  public record BoundedJson(String json, boolean truncated) {}

  /** 序列化决策输出并强制校验 1 MB Raft 帧上限，超限抛 {@link DmnEvaluationException}。 */
  public static String serializeOutputOrThrow(
      final Object convertedResult, final String decisionKey) {
    final String json = OBJECT_MAPPER.writeValueAsString(convertedResult);
    final int byteLength = json.getBytes(StandardCharsets.UTF_8).length;
    if (byteLength > DecisionEvaluationRecordValue.MAX_OUTPUT_JSON_BYTES) {
      throw new DmnEvaluationException(
          decisionKey,
          "Decision output JSON exceeds "
              + DecisionEvaluationRecordValue.MAX_OUTPUT_JSON_BYTES
              + " bytes limit: "
              + byteLength);
    }
    return json;
  }

  /** 有界序列化决策求值跟踪：超过 256 KB 时反向单趟 O(N) 优先保留目标决策（尾元素）并置 {@code truncated=true}。 */
  public static BoundedJson serializeTraceBounded(
      final List<EvaluatedDecisionTrace> traces, final boolean upstreamTruncated) {
    if (traces == null || traces.isEmpty()) {
      return new BoundedJson("[]", upstreamTruncated);
    }
    final int maxBytes = DecisionEvaluationRecordValue.MAX_TRACE_JSON_BYTES;
    final List<String> serializedReversed = new ArrayList<>(traces.size());
    int totalBytes = 2; // "[]"
    boolean truncated = upstreamTruncated;
    for (int i = traces.size() - 1; i >= 0; i--) {
      final String itemJson = OBJECT_MAPPER.writeValueAsString(traces.get(i));
      final int itemBytes =
          itemJson.getBytes(StandardCharsets.UTF_8).length + (serializedReversed.isEmpty() ? 0 : 1);
      if (totalBytes + itemBytes > maxBytes) {
        truncated = true;
        break;
      }
      serializedReversed.add(itemJson);
      totalBytes += itemBytes;
    }
    if (serializedReversed.isEmpty()) {
      return new BoundedJson("[]", true);
    }
    final StringBuilder sb = new StringBuilder(totalBytes);
    sb.append('[');
    for (int i = serializedReversed.size() - 1; i >= 0; i--) {
      if (i < serializedReversed.size() - 1) {
        sb.append(',');
      }
      sb.append(serializedReversed.get(i));
    }
    sb.append(']');
    return new BoundedJson(sb.toString(), truncated);
  }

  /** 截断异常消息至协议上限（4096 字符）。 */
  public static String truncateFailureMessage(final String message) {
    if (message == null) {
      return "";
    }
    if (message.length() <= DecisionEvaluationRecordValue.MAX_FAILURE_MESSAGE_CHARS) {
      return message;
    }
    return message.substring(0, DecisionEvaluationRecordValue.MAX_FAILURE_MESSAGE_CHARS);
  }

  /** 写入 {@link DecisionEvaluationLifeCycle#EVALUATED} 审计事件。 */
  public static long emitEvaluated(
      final LogEventWriter writer,
      final long evaluationId,
      final long requestId,
      final DecisionDefinitionRecord decisionDef,
      final String outputJson,
      final BoundedJson traceJson,
      final long processInstanceId,
      final long activityInstanceId,
      final long processDefinitionId,
      final String processDefinitionKey,
      final String activityDefinitionKey,
      final String tenantId) {
    final DecisionEvaluationRecord event =
        baseEvent(
                evaluationId,
                decisionDef,
                processInstanceId,
                activityInstanceId,
                processDefinitionId,
                processDefinitionKey,
                activityDefinitionKey,
                writer.millis(),
                tenantId)
            .setDecisionOutputJson(outputJson)
            .setEvaluatedDecisionsJson(traceJson.json())
            .setTraceTruncated(traceJson.truncated())
            .setState(DecisionEvaluationLifeCycle.EVALUATED.name());
    writer.addEvent(evaluationId, DecisionEvaluationLifeCycle.EVALUATED, requestId, event);
    return evaluationId;
  }

  /** 写入 {@link DecisionEvaluationLifeCycle#FAILED} 审计事件。 */
  public static long emitFailed(
      final LogEventWriter writer,
      final long evaluationId,
      final long requestId,
      final DecisionDefinitionRecord decisionDef,
      final String fallbackDecisionKey,
      final String failedDecisionKey,
      final String failureMessage,
      final long processInstanceId,
      final long activityInstanceId,
      final long processDefinitionId,
      final String processDefinitionKey,
      final String activityDefinitionKey,
      final String tenantId) {
    final String truncatedMsg = truncateFailureMessage(failureMessage);
    final DecisionEvaluationRecord event =
        baseEvent(
                evaluationId,
                decisionDef,
                processInstanceId,
                activityInstanceId,
                processDefinitionId,
                processDefinitionKey,
                activityDefinitionKey,
                writer.millis(),
                tenantId)
            .setDecisionOutputJson("")
            .setEvaluatedDecisionsJson("[]")
            .setTraceTruncated(false)
            .setState(DecisionEvaluationLifeCycle.FAILED.name())
            .setFailedDecisionKey(failedDecisionKey == null ? "" : failedDecisionKey)
            .setEvaluationFailureMessage(truncatedMsg);
    if (decisionDef == null && fallbackDecisionKey != null) {
      event.setDecisionDefinitionKey(fallbackDecisionKey);
    }
    writer.addEvent(evaluationId, DecisionEvaluationLifeCycle.FAILED, requestId, event);
    return evaluationId;
  }

  private static DecisionEvaluationRecord baseEvent(
      final long evaluationId,
      final DecisionDefinitionRecord decisionDef,
      final long processInstanceId,
      final long activityInstanceId,
      final long processDefinitionId,
      final String processDefinitionKey,
      final String activityDefinitionKey,
      final long evaluationTime,
      final String tenantId) {
    final DecisionEvaluationRecord event =
        new DecisionEvaluationRecord()
            .setDecisionEvaluationId(evaluationId)
            .setProcessInstanceId(processInstanceId)
            .setActivityInstanceId(activityInstanceId)
            .setProcessDefinitionId(processDefinitionId)
            .setProcessDefinitionKey(processDefinitionKey == null ? "" : processDefinitionKey)
            .setActivityDefinitionKey(activityDefinitionKey == null ? "" : activityDefinitionKey)
            .setEvaluationTime(evaluationTime)
            .setTenantId(tenantId);
    if (decisionDef != null) {
      event
          .setDecisionDefinitionId(decisionDef.getDecisionDefinitionId())
          .setDecisionDefinitionKey(decisionDef.getDecisionDefinitionKeyBuffer())
          .setDecisionDefinitionName(decisionDef.getDecisionDefinitionNameBuffer())
          .setDecisionDefinitionVersion(decisionDef.getDecisionDefinitionVersion())
          .setDecisionRequirementDefinitionId(decisionDef.getDecisionRequirementDefinitionId())
          .setDecisionRequirementDefinitionKey(
              decisionDef.getDecisionRequirementDefinitionKeyBuffer());
    }
    return event;
  }
}
