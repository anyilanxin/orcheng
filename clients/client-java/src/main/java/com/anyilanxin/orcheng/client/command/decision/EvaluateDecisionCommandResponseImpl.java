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
package com.anyilanxin.orcheng.client.command.decision;

import com.anyilanxin.orcheng.gateway.grpc.service.DecisionServiceOuterClass;

public final class EvaluateDecisionCommandResponseImpl implements EvaluateDecisionCommandResponse {

  private final long decisionEvaluationId;
  private final long decisionDefinitionId;
  private final String decisionDefinitionKey;
  private final String decisionDefinitionName;
  private final int decisionDefinitionVersion;
  private final long decisionRequirementDefinitionId;
  private final String decisionRequirementDefinitionKey;
  private final String decisionOutputJson;
  private final String evaluatedDecisionsJson;
  private final boolean traceTruncated;
  private final String failedDecisionKey;
  private final String failureMessage;

  public EvaluateDecisionCommandResponseImpl(
      final DecisionServiceOuterClass.EvaluateDecisionResponse response) {
    this.decisionEvaluationId = response.getDecisionEvaluationId();
    this.decisionDefinitionId = response.getDecisionDefinitionId();
    this.decisionDefinitionKey = response.getDecisionDefinitionKey();
    this.decisionDefinitionName = response.getDecisionDefinitionName();
    this.decisionDefinitionVersion = response.getDecisionDefinitionVersion();
    this.decisionRequirementDefinitionId = response.getDecisionRequirementDefinitionId();
    this.decisionRequirementDefinitionKey = response.getDecisionRequirementDefinitionKey();
    this.decisionOutputJson = response.getDecisionOutputJson();
    this.evaluatedDecisionsJson = response.getEvaluatedDecisionsJson();
    this.traceTruncated = response.getTraceTruncated();
    this.failedDecisionKey = response.getFailedDecisionKey();
    this.failureMessage = response.getFailureMessage();
  }

  @Override
  public long getDecisionEvaluationId() {
    return decisionEvaluationId;
  }

  @Override
  public long getDecisionDefinitionId() {
    return decisionDefinitionId;
  }

  @Override
  public String getDecisionDefinitionKey() {
    return decisionDefinitionKey;
  }

  @Override
  public String getDecisionDefinitionName() {
    return decisionDefinitionName;
  }

  @Override
  public int getDecisionDefinitionVersion() {
    return decisionDefinitionVersion;
  }

  @Override
  public long getDecisionRequirementDefinitionId() {
    return decisionRequirementDefinitionId;
  }

  @Override
  public String getDecisionRequirementDefinitionKey() {
    return decisionRequirementDefinitionKey;
  }

  @Override
  public String getDecisionOutputJson() {
    return decisionOutputJson;
  }

  @Override
  public String getEvaluatedDecisionsJson() {
    return evaluatedDecisionsJson;
  }

  @Override
  public boolean isTraceTruncated() {
    return traceTruncated;
  }

  @Override
  public String getFailedDecisionKey() {
    return failedDecisionKey;
  }

  @Override
  public String getFailureMessage() {
    return failureMessage;
  }
}
