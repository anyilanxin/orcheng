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

/** 决策需求定义表行。 */
public final class DecisionRequirementDefinitionDbModel {
  private long decisionRequirementDefinitionId;
  private String decisionRequirementDefinitionKey;
  private String decisionRequirementDefinitionName;
  private int version;
  private Long deploymentId;
  private Long resourceDefinitionId;
  private String resourceName;
  private String checksum;
  private String resourceContent;
  private String tenantId;
  private String state;
  private String extendedData;
  private Integer shardId;

  public long getDecisionRequirementDefinitionId() {
    return decisionRequirementDefinitionId;
  }

  public void setDecisionRequirementDefinitionId(final long decisionRequirementDefinitionId) {
    this.decisionRequirementDefinitionId = decisionRequirementDefinitionId;
  }

  public String getDecisionRequirementDefinitionKey() {
    return decisionRequirementDefinitionKey;
  }

  public void setDecisionRequirementDefinitionKey(final String decisionRequirementDefinitionKey) {
    this.decisionRequirementDefinitionKey = decisionRequirementDefinitionKey;
  }

  public String getDecisionRequirementDefinitionName() {
    return decisionRequirementDefinitionName;
  }

  public void setDecisionRequirementDefinitionName(final String decisionRequirementDefinitionName) {
    this.decisionRequirementDefinitionName = decisionRequirementDefinitionName;
  }

  public int getVersion() {
    return version;
  }

  public void setVersion(final int version) {
    this.version = version;
  }

  public Long getDeploymentId() {
    return deploymentId;
  }

  public void setDeploymentId(final Long deploymentId) {
    this.deploymentId = deploymentId;
  }

  public Long getResourceDefinitionId() {
    return resourceDefinitionId;
  }

  public void setResourceDefinitionId(final Long resourceDefinitionId) {
    this.resourceDefinitionId = resourceDefinitionId;
  }

  public String getResourceName() {
    return resourceName;
  }

  public void setResourceName(final String resourceName) {
    this.resourceName = resourceName;
  }

  public String getChecksum() {
    return checksum;
  }

  public void setChecksum(final String checksum) {
    this.checksum = checksum;
  }

  public String getResourceContent() {
    return resourceContent;
  }

  public void setResourceContent(final String resourceContent) {
    this.resourceContent = resourceContent;
  }

  public String getTenantId() {
    return tenantId;
  }

  public void setTenantId(final String tenantId) {
    this.tenantId = tenantId;
  }

  public String getState() {
    return state;
  }

  public void setState(final String state) {
    this.state = state;
  }

  public String getExtendedData() {
    return extendedData;
  }

  public void setExtendedData(final String extendedData) {
    this.extendedData = extendedData;
  }

  public Integer getShardId() {
    return shardId;
  }

  public void setShardId(final Integer shardId) {
    this.shardId = shardId;
  }
}
