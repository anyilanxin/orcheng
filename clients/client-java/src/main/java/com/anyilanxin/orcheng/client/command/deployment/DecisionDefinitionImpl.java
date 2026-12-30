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
package com.anyilanxin.orcheng.client.command.deployment;

import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceOuterClass;
import lombok.EqualsAndHashCode;
import lombok.ToString;

@ToString
@EqualsAndHashCode
public final class DecisionDefinitionImpl implements DecisionDefinition {
  private final String dmnDecisionId;
  private final String dmnDecisionName;
  private final int version;
  private final long decisionKey;
  private final String dmnDecisionRequirementsId;
  private final long decisionRequirementsKey;
  private final String versionTag;
  private final int historyTimeToLive;
  private final String resourceName;
  private final String tenantId;

  public DecisionDefinitionImpl(
      final DeploymentServiceOuterClass.DecisionDefinition decisionDefinition) {
    this.dmnDecisionId = decisionDefinition.getDecisionDefinitionKey();
    this.dmnDecisionName = decisionDefinition.getDecisionDefinitionName();
    this.version = decisionDefinition.getDecisionDefinitionVersion();
    this.decisionKey = decisionDefinition.getDecisionDefinitionId();
    this.dmnDecisionRequirementsId = decisionDefinition.getDecisionRequirementDefinitionKey();
    this.decisionRequirementsKey = decisionDefinition.getDecisionRequirementDefinitionId();
    this.versionTag = decisionDefinition.getVersionTag();
    this.historyTimeToLive = decisionDefinition.getHistoryTimeToLive();
    this.resourceName = decisionDefinition.getResourceName();
    this.tenantId = decisionDefinition.getTenantId();
  }

  @Override
  public String getDmnDecisionId() {
    return dmnDecisionId;
  }

  @Override
  public String getDmnDecisionName() {
    return dmnDecisionName;
  }

  @Override
  public int getVersion() {
    return version;
  }

  @Override
  public long getDecisionKey() {
    return decisionKey;
  }

  @Override
  public String getDmnDecisionRequirementsId() {
    return dmnDecisionRequirementsId;
  }

  @Override
  public long getDecisionRequirementsKey() {
    return decisionRequirementsKey;
  }

  @Override
  public String getVersionTag() {
    return versionTag;
  }

  @Override
  public int getHistoryTimeToLive() {
    return historyTimeToLive;
  }

  @Override
  public String getResourceName() {
    return resourceName;
  }

  @Override
  public String getTenantId() {
    return tenantId;
  }
}
