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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision.DecisionEvaluateResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/**
 * 独立决策评估响应 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public final class DecisionEvaluateResponseRecord
    extends UnifiedRecordValue<DecisionEvaluateResponseRecord>
    implements DecisionEvaluateResponseRecordValue {

  private final LongProperty decisionEvaluationIdProp =
      new LongProperty(1, "DECISION_EVALUATION_ID", -1L);
  private final LongProperty decisionDefinitionIdProp =
      new LongProperty(2, "DECISION_DEFINITION_ID", -1L);
  private final StringProperty decisionDefinitionKeyProp =
      new StringProperty(3, "DECISION_DEFINITION_KEY", "");
  private final StringProperty decisionDefinitionNameProp =
      new StringProperty(4, "DECISION_DEFINITION_NAME", "");
  private final IntegerProperty decisionDefinitionVersionProp =
      new IntegerProperty(5, "DECISION_DEFINITION_VERSION", 0);
  private final LongProperty decisionRequirementDefinitionIdProp =
      new LongProperty(6, "DECISION_REQUIREMENT_DEFINITION_ID", -1L);
  private final StringProperty decisionRequirementDefinitionKeyProp =
      new StringProperty(7, "DECISION_REQUIREMENT_DEFINITION_KEY", "");
  private final StringProperty decisionOutputJsonProp =
      new StringProperty(8, "DECISION_OUTPUT_JSON", "");
  private final StringProperty evaluatedDecisionsJsonProp =
      new StringProperty(9, "EVALUATED_DECISIONS_JSON", "");
  private final BooleanProperty traceTruncatedProp =
      new BooleanProperty(10, "TRACE_TRUNCATED", false);
  private final StringProperty failedDecisionKeyProp =
      new StringProperty(11, "FAILED_DECISION_KEY", "");
  private final StringProperty failureMessageProp = new StringProperty(12, "FAILURE_MESSAGE", "");

  public DecisionEvaluateResponseRecord() {
    super(12);
    declareProperty(decisionEvaluationIdProp)
        .declareProperty(decisionDefinitionIdProp)
        .declareProperty(decisionDefinitionKeyProp)
        .declareProperty(decisionDefinitionNameProp)
        .declareProperty(decisionDefinitionVersionProp)
        .declareProperty(decisionRequirementDefinitionIdProp)
        .declareProperty(decisionRequirementDefinitionKeyProp)
        .declareProperty(decisionOutputJsonProp)
        .declareProperty(evaluatedDecisionsJsonProp)
        .declareProperty(traceTruncatedProp)
        .declareProperty(failedDecisionKeyProp)
        .declareProperty(failureMessageProp);
  }

  @Override
  public long getDecisionEvaluationId() {
    return decisionEvaluationIdProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionEvaluationId(final long decisionEvaluationId) {
    decisionEvaluationIdProp.setValue(decisionEvaluationId);
    return this;
  }

  @Override
  public long getDecisionDefinitionId() {
    return decisionDefinitionIdProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionId(final long decisionDefinitionId) {
    decisionDefinitionIdProp.setValue(decisionDefinitionId);
    return this;
  }

  @Override
  public String getDecisionDefinitionKey() {
    return bufferAsString(decisionDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getDecisionDefinitionKeyBuffer() {
    return decisionDefinitionKeyProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionKey(
      final String decisionDefinitionKey) {
    if (decisionDefinitionKey != null) {
      decisionDefinitionKeyProp.setValue(wrapString(decisionDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionKey(
      final DirectBuffer decisionDefinitionKey) {
    decisionDefinitionKeyProp.setValue(decisionDefinitionKey);
    return this;
  }

  @Override
  public String getDecisionDefinitionName() {
    return bufferAsString(decisionDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getDecisionDefinitionNameBuffer() {
    return decisionDefinitionNameProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionName(
      final String decisionDefinitionName) {
    if (decisionDefinitionName != null) {
      decisionDefinitionNameProp.setValue(wrapString(decisionDefinitionName));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionName(
      final DirectBuffer decisionDefinitionName) {
    decisionDefinitionNameProp.setValue(decisionDefinitionName);
    return this;
  }

  @Override
  public int getDecisionDefinitionVersion() {
    return decisionDefinitionVersionProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionDefinitionVersion(
      final int decisionDefinitionVersion) {
    decisionDefinitionVersionProp.setValue(decisionDefinitionVersion);
    return this;
  }

  @Override
  public long getDecisionRequirementDefinitionId() {
    return decisionRequirementDefinitionIdProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionRequirementDefinitionId(
      final long decisionRequirementDefinitionId) {
    decisionRequirementDefinitionIdProp.setValue(decisionRequirementDefinitionId);
    return this;
  }

  @Override
  public String getDecisionRequirementDefinitionKey() {
    return bufferAsString(decisionRequirementDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getDecisionRequirementDefinitionKeyBuffer() {
    return decisionRequirementDefinitionKeyProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionRequirementDefinitionKey(
      final String decisionRequirementDefinitionKey) {
    if (decisionRequirementDefinitionKey != null) {
      decisionRequirementDefinitionKeyProp.setValue(wrapString(decisionRequirementDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setDecisionRequirementDefinitionKey(
      final DirectBuffer decisionRequirementDefinitionKey) {
    decisionRequirementDefinitionKeyProp.setValue(decisionRequirementDefinitionKey);
    return this;
  }

  @Override
  public String getDecisionOutputJson() {
    return bufferAsString(decisionOutputJsonProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getDecisionOutputJsonBuffer() {
    return decisionOutputJsonProp.getValue();
  }

  public DecisionEvaluateResponseRecord setDecisionOutputJson(final String decisionOutputJson) {
    if (decisionOutputJson != null) {
      decisionOutputJsonProp.setValue(wrapString(decisionOutputJson));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setDecisionOutputJson(
      final DirectBuffer decisionOutputJson) {
    decisionOutputJsonProp.setValue(decisionOutputJson);
    return this;
  }

  @Override
  public String getEvaluatedDecisionsJson() {
    return bufferAsString(evaluatedDecisionsJsonProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getEvaluatedDecisionsJsonBuffer() {
    return evaluatedDecisionsJsonProp.getValue();
  }

  public DecisionEvaluateResponseRecord setEvaluatedDecisionsJson(
      final String evaluatedDecisionsJson) {
    if (evaluatedDecisionsJson != null) {
      evaluatedDecisionsJsonProp.setValue(wrapString(evaluatedDecisionsJson));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setEvaluatedDecisionsJson(
      final DirectBuffer evaluatedDecisionsJson) {
    evaluatedDecisionsJsonProp.setValue(evaluatedDecisionsJson);
    return this;
  }

  @Override
  public boolean isTraceTruncated() {
    return traceTruncatedProp.getValue();
  }

  public DecisionEvaluateResponseRecord setTraceTruncated(final boolean traceTruncated) {
    traceTruncatedProp.setValue(traceTruncated);
    return this;
  }

  @Override
  public String getFailedDecisionKey() {
    return bufferAsString(failedDecisionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getFailedDecisionKeyBuffer() {
    return failedDecisionKeyProp.getValue();
  }

  public DecisionEvaluateResponseRecord setFailedDecisionKey(final String failedDecisionKey) {
    if (failedDecisionKey != null) {
      failedDecisionKeyProp.setValue(wrapString(failedDecisionKey));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setFailedDecisionKey(final DirectBuffer failedDecisionKey) {
    failedDecisionKeyProp.setValue(failedDecisionKey);
    return this;
  }

  @Override
  public String getFailureMessage() {
    return bufferAsString(failureMessageProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getFailureMessageBuffer() {
    return failureMessageProp.getValue();
  }

  public DecisionEvaluateResponseRecord setFailureMessage(final String failureMessage) {
    if (failureMessage != null) {
      failureMessageProp.setValue(wrapString(failureMessage));
    }
    return this;
  }

  public DecisionEvaluateResponseRecord setFailureMessage(final DirectBuffer failureMessage) {
    failureMessageProp.setValue(failureMessage);
    return this;
  }

  @Override
  protected DecisionEvaluateResponseRecord newRecord() {
    return new DecisionEvaluateResponseRecord();
  }
}
