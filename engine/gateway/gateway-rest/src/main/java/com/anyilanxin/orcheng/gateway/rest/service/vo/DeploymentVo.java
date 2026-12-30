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
package com.anyilanxin.orcheng.gateway.rest.service.vo;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DecisionRequirementDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentCreateResponseRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentDecisionDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentProcessDefinitionResponseRecordValue;
import java.util.List;

/**
 * 部署结果。
 *
 * @param deploymentKey 部署 key
 * @param tenantId 租户
 * @param processDefinitions 本次部署的流程定义列表
 * @param decisionDefinitions 本次部署的决策定义列表
 * @param decisionRequirementDefinitions 本次部署的决策需求定义列表
 * @author zxuanhong
 * @since 2026.9.0
 */
public record DeploymentVo(
    long deploymentKey,
    String tenantId,
    List<ProcessDefinitionVo> processDefinitions,
    List<DecisionDefinitionVo> decisionDefinitions,
    List<DecisionRequirementDefinitionVo> decisionRequirementDefinitions) {

  /** 部署内的流程定义。 */
  public record ProcessDefinitionVo(
      long processDefinitionId, String processDefinitionKey, int version, String resourceName) {}

  /** 部署内的决策定义。 */
  public record DecisionDefinitionVo(
      long decisionDefinitionId,
      String decisionDefinitionKey,
      String decisionDefinitionName,
      int version,
      String versionTag,
      int historyTimeToLive,
      long decisionRequirementDefinitionId,
      String decisionRequirementDefinitionKey,
      String resourceName) {}

  /** 部署内的决策需求定义。 */
  public record DecisionRequirementDefinitionVo(
      long decisionRequirementDefinitionId,
      String decisionRequirementDefinitionKey,
      String decisionRequirementDefinitionName,
      int version,
      String resourceName) {}

  public static DeploymentVo of(final DeploymentCreateResponseRecordValue value) {
    final List<ProcessDefinitionVo> processDefinitions =
        value.getProcessDefinitions().stream().map(DeploymentVo::toProcessDefinition).toList();
    final List<DecisionDefinitionVo> decisionDefinitions =
        value.getDecisionDefinitions().stream().map(DeploymentVo::toDecisionDefinition).toList();
    final List<DecisionRequirementDefinitionVo> decisionRequirementDefinitions =
        value.getDecisionRequirementDefinitions().stream()
            .map(DeploymentVo::toDecisionRequirementDefinition)
            .toList();
    return new DeploymentVo(
        value.getDeploymentId(),
        value.getTenantId(),
        processDefinitions,
        decisionDefinitions,
        decisionRequirementDefinitions);
  }

  private static ProcessDefinitionVo toProcessDefinition(
      final DeploymentProcessDefinitionResponseRecordValue value) {
    return new ProcessDefinitionVo(
        value.getProcessDefinitionId(),
        value.getProcessDefinitionKey(),
        value.getProcessDefinitionVersion(),
        value.getResourceDefinitionName());
  }

  private static DecisionDefinitionVo toDecisionDefinition(
      final DeploymentDecisionDefinitionResponseRecordValue value) {
    return new DecisionDefinitionVo(
        value.getDecisionDefinitionId(),
        value.getDecisionDefinitionKey(),
        value.getDecisionDefinitionName(),
        value.getDecisionDefinitionVersion(),
        value.getVersionTag(),
        value.getHistoryTimeToLive(),
        value.getDecisionRequirementDefinitionId(),
        value.getDecisionRequirementDefinitionKey(),
        value.getResourceDefinitionName());
  }

  private static DecisionRequirementDefinitionVo toDecisionRequirementDefinition(
      final DecisionRequirementDefinitionResponseRecordValue value) {
    return new DecisionRequirementDefinitionVo(
        value.getDecisionRequirementDefinitionId(),
        value.getDecisionRequirementDefinitionKey(),
        value.getDecisionRequirementDefinitionName(),
        value.getDecisionRequirementsVersion(),
        value.getResourceDefinitionName());
  }
}
