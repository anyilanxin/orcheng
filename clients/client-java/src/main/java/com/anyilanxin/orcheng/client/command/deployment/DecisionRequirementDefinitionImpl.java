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
public final class DecisionRequirementDefinitionImpl implements DecisionRequirementDefinition {
  private final String dmnDecisionRequirementsId;
  private final String dmnDecisionRequirementsName;
  private final int version;
  private final long decisionRequirementsKey;
  private final String resourceName;
  private final String tenantId;

  public DecisionRequirementDefinitionImpl(
      final DeploymentServiceOuterClass.DecisionRequirementDefinition drd) {
    this.dmnDecisionRequirementsId = drd.getDecisionRequirementDefinitionKey();
    this.dmnDecisionRequirementsName = drd.getDecisionRequirementDefinitionName();
    this.version = drd.getDecisionRequirementsVersion();
    this.decisionRequirementsKey = drd.getDecisionRequirementDefinitionId();
    this.resourceName = drd.getResourceName();
    this.tenantId = drd.getTenantId();
  }

  @Override
  public String getDmnDecisionRequirementsId() {
    return dmnDecisionRequirementsId;
  }

  @Override
  public String getDmnDecisionRequirementsName() {
    return dmnDecisionRequirementsName;
  }

  @Override
  public int getVersion() {
    return version;
  }

  @Override
  public long getDecisionRequirementsKey() {
    return decisionRequirementsKey;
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
