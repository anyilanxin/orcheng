/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.sink.rdbms.model;

import java.sql.Timestamp;

/** 决策评估审计表行。 */
public final class DecisionEvaluationDbModel {
  private long decisionEvaluationId;
  private Long decisionDefinitionId;
  private String decisionDefinitionKey;
  private String decisionDefinitionName;
  private Integer decisionDefinitionVersion;
  private Long decisionRequirementDefinitionId;
  private String decisionRequirementDefinitionKey;
  private String decisionOutputJson;
  private String evaluatedDecisionsJson;
  private Boolean traceTruncated;
  private String state;
  private String failedDecisionKey;
  private String evaluationFailureMessage;
  private Long processInstanceId;
  private Long activityInstanceId;
  private Long processDefinitionId;
  private String processDefinitionKey;
  private String activityDefinitionKey;
  private Timestamp evaluationTime;
  private String tenantId;
  private Integer shardId;

  public long getDecisionEvaluationId() {
    return decisionEvaluationId;
  }

  public void setDecisionEvaluationId(final long decisionEvaluationId) {
    this.decisionEvaluationId = decisionEvaluationId;
  }

  public Long getDecisionDefinitionId() {
    return decisionDefinitionId;
  }

  public void setDecisionDefinitionId(final Long decisionDefinitionId) {
    this.decisionDefinitionId = decisionDefinitionId;
  }

  public String getDecisionDefinitionKey() {
    return decisionDefinitionKey;
  }

  public void setDecisionDefinitionKey(final String decisionDefinitionKey) {
    this.decisionDefinitionKey = decisionDefinitionKey;
  }

  public String getDecisionDefinitionName() {
    return decisionDefinitionName;
  }

  public void setDecisionDefinitionName(final String decisionDefinitionName) {
    this.decisionDefinitionName = decisionDefinitionName;
  }

  public Integer getDecisionDefinitionVersion() {
    return decisionDefinitionVersion;
  }

  public void setDecisionDefinitionVersion(final Integer decisionDefinitionVersion) {
    this.decisionDefinitionVersion = decisionDefinitionVersion;
  }

  public Long getDecisionRequirementDefinitionId() {
    return decisionRequirementDefinitionId;
  }

  public void setDecisionRequirementDefinitionId(final Long decisionRequirementDefinitionId) {
    this.decisionRequirementDefinitionId = decisionRequirementDefinitionId;
  }

  public String getDecisionRequirementDefinitionKey() {
    return decisionRequirementDefinitionKey;
  }

  public void setDecisionRequirementDefinitionKey(final String decisionRequirementDefinitionKey) {
    this.decisionRequirementDefinitionKey = decisionRequirementDefinitionKey;
  }

  public String getDecisionOutputJson() {
    return decisionOutputJson;
  }

  public void setDecisionOutputJson(final String decisionOutputJson) {
    this.decisionOutputJson = decisionOutputJson;
  }

  public String getEvaluatedDecisionsJson() {
    return evaluatedDecisionsJson;
  }

  public void setEvaluatedDecisionsJson(final String evaluatedDecisionsJson) {
    this.evaluatedDecisionsJson = evaluatedDecisionsJson;
  }

  public Boolean getTraceTruncated() {
    return traceTruncated;
  }

  public void setTraceTruncated(final Boolean traceTruncated) {
    this.traceTruncated = traceTruncated;
  }

  public String getState() {
    return state;
  }

  public void setState(final String state) {
    this.state = state;
  }

  public String getFailedDecisionKey() {
    return failedDecisionKey;
  }

  public void setFailedDecisionKey(final String failedDecisionKey) {
    this.failedDecisionKey = failedDecisionKey;
  }

  public String getEvaluationFailureMessage() {
    return evaluationFailureMessage;
  }

  public void setEvaluationFailureMessage(final String evaluationFailureMessage) {
    this.evaluationFailureMessage = evaluationFailureMessage;
  }

  public Long getProcessInstanceId() {
    return processInstanceId;
  }

  public void setProcessInstanceId(final Long processInstanceId) {
    this.processInstanceId = processInstanceId;
  }

  public Long getActivityInstanceId() {
    return activityInstanceId;
  }

  public void setActivityInstanceId(final Long activityInstanceId) {
    this.activityInstanceId = activityInstanceId;
  }

  public Long getProcessDefinitionId() {
    return processDefinitionId;
  }

  public void setProcessDefinitionId(final Long processDefinitionId) {
    this.processDefinitionId = processDefinitionId;
  }

  public String getProcessDefinitionKey() {
    return processDefinitionKey;
  }

  public void setProcessDefinitionKey(final String processDefinitionKey) {
    this.processDefinitionKey = processDefinitionKey;
  }

  public String getActivityDefinitionKey() {
    return activityDefinitionKey;
  }

  public void setActivityDefinitionKey(final String activityDefinitionKey) {
    this.activityDefinitionKey = activityDefinitionKey;
  }

  public Timestamp getEvaluationTime() {
    return evaluationTime;
  }

  public void setEvaluationTime(final Timestamp evaluationTime) {
    this.evaluationTime = evaluationTime;
  }

  public String getTenantId() {
    return tenantId;
  }

  public void setTenantId(final String tenantId) {
    this.tenantId = tenantId;
  }

  public Integer getShardId() {
    return shardId;
  }

  public void setShardId(final Integer shardId) {
    this.shardId = shardId;
  }
}
