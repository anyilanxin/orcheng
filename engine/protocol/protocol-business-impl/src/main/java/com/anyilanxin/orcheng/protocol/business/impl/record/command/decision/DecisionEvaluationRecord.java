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
package com.anyilanxin.orcheng.protocol.business.impl.record.command.decision;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.STATE;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/**
 * 决策评估审计事件 Record（纯 EVENT，由 Sink 导出并支持历史清理）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public final class DecisionEvaluationRecord extends UnifiedRecordValue<DecisionEvaluationRecord>
    implements DecisionEvaluationRecordValue {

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
  private final StringProperty stateProp = new StringProperty(11, STATE, "");
  private final StringProperty failedDecisionKeyProp =
      new StringProperty(12, "FAILED_DECISION_KEY", "");
  private final StringProperty evaluationFailureMessageProp =
      new StringProperty(13, "EVALUATION_FAILURE_MESSAGE", "");
  private final LongProperty processInstanceIdProp = new LongProperty(14, PROCESS_INSTANCE_ID, -1L);
  private final LongProperty activityInstanceIdProp =
      new LongProperty(15, ACTIVITY_INSTANCE_ID, -1L);
  private final LongProperty processDefinitionIdProp =
      new LongProperty(16, PROCESS_DEFINITION_ID, -1L);
  private final StringProperty processDefinitionKeyProp =
      new StringProperty(17, PROCESS_DEFINITION_KEY, "");
  private final StringProperty activityDefinitionKeyProp =
      new StringProperty(18, ACTIVITY_DEFINITION_KEY, "");
  private final LongProperty evaluationTimeProp = new LongProperty(19, "EVALUATION_TIME", 0L);
  private final StringProperty tenantIdProp =
      new StringProperty(20, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);

  public DecisionEvaluationRecord() {
    super(20);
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
        .declareProperty(stateProp)
        .declareProperty(failedDecisionKeyProp)
        .declareProperty(evaluationFailureMessageProp)
        .declareProperty(processInstanceIdProp)
        .declareProperty(activityInstanceIdProp)
        .declareProperty(processDefinitionIdProp)
        .declareProperty(processDefinitionKeyProp)
        .declareProperty(activityDefinitionKeyProp)
        .declareProperty(evaluationTimeProp)
        .declareProperty(tenantIdProp);
  }

  @Override
  public long getDecisionEvaluationId() {
    return decisionEvaluationIdProp.getValue();
  }

  public DecisionEvaluationRecord setDecisionEvaluationId(final long decisionEvaluationId) {
    decisionEvaluationIdProp.setValue(decisionEvaluationId);
    return this;
  }

  @Override
  public long getDecisionDefinitionId() {
    return decisionDefinitionIdProp.getValue();
  }

  public DecisionEvaluationRecord setDecisionDefinitionId(final long decisionDefinitionId) {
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

  public DecisionEvaluationRecord setDecisionDefinitionKey(final String decisionDefinitionKey) {
    if (decisionDefinitionKey != null) {
      decisionDefinitionKeyProp.setValue(wrapString(decisionDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluationRecord setDecisionDefinitionKey(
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

  public DecisionEvaluationRecord setDecisionDefinitionName(final String decisionDefinitionName) {
    if (decisionDefinitionName != null) {
      decisionDefinitionNameProp.setValue(wrapString(decisionDefinitionName));
    }
    return this;
  }

  public DecisionEvaluationRecord setDecisionDefinitionName(
      final DirectBuffer decisionDefinitionName) {
    decisionDefinitionNameProp.setValue(decisionDefinitionName);
    return this;
  }

  @Override
  public int getDecisionDefinitionVersion() {
    return decisionDefinitionVersionProp.getValue();
  }

  public DecisionEvaluationRecord setDecisionDefinitionVersion(
      final int decisionDefinitionVersion) {
    decisionDefinitionVersionProp.setValue(decisionDefinitionVersion);
    return this;
  }

  @Override
  public long getDecisionRequirementDefinitionId() {
    return decisionRequirementDefinitionIdProp.getValue();
  }

  public DecisionEvaluationRecord setDecisionRequirementDefinitionId(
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

  public DecisionEvaluationRecord setDecisionRequirementDefinitionKey(
      final String decisionRequirementDefinitionKey) {
    if (decisionRequirementDefinitionKey != null) {
      decisionRequirementDefinitionKeyProp.setValue(wrapString(decisionRequirementDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluationRecord setDecisionRequirementDefinitionKey(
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

  public DecisionEvaluationRecord setDecisionOutputJson(final String decisionOutputJson) {
    if (decisionOutputJson != null) {
      decisionOutputJsonProp.setValue(wrapString(decisionOutputJson));
    }
    return this;
  }

  public DecisionEvaluationRecord setDecisionOutputJson(final DirectBuffer decisionOutputJson) {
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

  public DecisionEvaluationRecord setEvaluatedDecisionsJson(final String evaluatedDecisionsJson) {
    if (evaluatedDecisionsJson != null) {
      evaluatedDecisionsJsonProp.setValue(wrapString(evaluatedDecisionsJson));
    }
    return this;
  }

  public DecisionEvaluationRecord setEvaluatedDecisionsJson(
      final DirectBuffer evaluatedDecisionsJson) {
    evaluatedDecisionsJsonProp.setValue(evaluatedDecisionsJson);
    return this;
  }

  @Override
  public boolean isTraceTruncated() {
    return traceTruncatedProp.getValue();
  }

  public DecisionEvaluationRecord setTraceTruncated(final boolean traceTruncated) {
    traceTruncatedProp.setValue(traceTruncated);
    return this;
  }

  @Override
  public String getState() {
    return bufferAsString(stateProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getStateBuffer() {
    return stateProp.getValue();
  }

  public DecisionEvaluationRecord setState(final String state) {
    if (state != null) {
      stateProp.setValue(wrapString(state));
    }
    return this;
  }

  public DecisionEvaluationRecord setState(final DirectBuffer state) {
    stateProp.setValue(state);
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

  public DecisionEvaluationRecord setFailedDecisionKey(final String failedDecisionKey) {
    if (failedDecisionKey != null) {
      failedDecisionKeyProp.setValue(wrapString(failedDecisionKey));
    }
    return this;
  }

  public DecisionEvaluationRecord setFailedDecisionKey(final DirectBuffer failedDecisionKey) {
    failedDecisionKeyProp.setValue(failedDecisionKey);
    return this;
  }

  @Override
  public String getEvaluationFailureMessage() {
    return bufferAsString(evaluationFailureMessageProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getEvaluationFailureMessageBuffer() {
    return evaluationFailureMessageProp.getValue();
  }

  public DecisionEvaluationRecord setEvaluationFailureMessage(
      final String evaluationFailureMessage) {
    if (evaluationFailureMessage != null) {
      evaluationFailureMessageProp.setValue(wrapString(evaluationFailureMessage));
    }
    return this;
  }

  public DecisionEvaluationRecord setEvaluationFailureMessage(
      final DirectBuffer evaluationFailureMessage) {
    evaluationFailureMessageProp.setValue(evaluationFailureMessage);
    return this;
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public DecisionEvaluationRecord setProcessInstanceId(final long processInstanceId) {
    processInstanceIdProp.setValue(processInstanceId);
    return this;
  }

  @Override
  public long getActivityInstanceId() {
    return activityInstanceIdProp.getValue();
  }

  public DecisionEvaluationRecord setActivityInstanceId(final long activityInstanceId) {
    activityInstanceIdProp.setValue(activityInstanceId);
    return this;
  }

  @Override
  public long getProcessDefinitionId() {
    return processDefinitionIdProp.getValue();
  }

  public DecisionEvaluationRecord setProcessDefinitionId(final long processDefinitionId) {
    processDefinitionIdProp.setValue(processDefinitionId);
    return this;
  }

  @Override
  public String getProcessDefinitionKey() {
    return bufferAsString(processDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getProcessDefinitionKeyBuffer() {
    return processDefinitionKeyProp.getValue();
  }

  public DecisionEvaluationRecord setProcessDefinitionKey(final String processDefinitionKey) {
    if (processDefinitionKey != null) {
      processDefinitionKeyProp.setValue(wrapString(processDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluationRecord setProcessDefinitionKey(final DirectBuffer processDefinitionKey) {
    processDefinitionKeyProp.setValue(processDefinitionKey);
    return this;
  }

  @Override
  public String getActivityDefinitionKey() {
    return bufferAsString(activityDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getActivityDefinitionKeyBuffer() {
    return activityDefinitionKeyProp.getValue();
  }

  public DecisionEvaluationRecord setActivityDefinitionKey(final String activityDefinitionKey) {
    if (activityDefinitionKey != null) {
      activityDefinitionKeyProp.setValue(wrapString(activityDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluationRecord setActivityDefinitionKey(
      final DirectBuffer activityDefinitionKey) {
    activityDefinitionKeyProp.setValue(activityDefinitionKey);
    return this;
  }

  @Override
  public long getEvaluationTime() {
    return evaluationTimeProp.getValue();
  }

  public DecisionEvaluationRecord setEvaluationTime(final long evaluationTime) {
    evaluationTimeProp.setValue(evaluationTime);
    return this;
  }

  @Override
  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public DecisionEvaluationRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public DecisionEvaluationRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  protected DecisionEvaluationRecord newRecord() {
    return new DecisionEvaluationRecord();
  }
}
