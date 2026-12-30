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
package com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.List;
import java.util.function.BiFunction;

/**
 * DMN 资源域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableDmnResourceRepository extends ShardDataSplit {
  DecisionDefinitionRecord getDecision(long key);

  void getDecision(long key, DeploymentRecord record);

  int getDecisionVersion(String decisionDefinitionKey, String tenantId);

  DecisionDefinitionRecord getLatestDecisionByKey(String tenantId, String decisionKey);

  DecisionDefinitionRecord getDecisionByKeyAndVersion(
      String tenantId, String decisionKey, int version);

  DecisionDefinitionRecord getDecisionByKeyAndVersionTag(
      String tenantId, String decisionKey, String versionTag);

  DecisionDefinitionRecord getDecisionByDeploymentAndKey(long deploymentId, String decisionKey);

  List<DecisionDefinitionRecord> getDecisionsByRequirementId(long drdId);

  /**
   * 按决策定义主键严格递增游标遍历（{@code startAfterId <= 0} 从头扫）。
   *
   * <p>注意：回调收到的 {@link DecisionDefinitionRecord} 为复用缓冲区实例，若需跨回调保留请自行拷贝。
   */
  void whileDecisionRecord(
      long startAfterId, BiFunction<Long, DecisionDefinitionRecord, Boolean> callback);

  DecisionRequirementDefinitionRecord getDecisionRequirement(long key);

  void getDecisionRequirement(long key, DeploymentRecord record);

  int getDecisionRequirementVersion(String decisionRequirementDefinitionKey, String tenantId);

  DecisionRequirementDefinitionRecord getLatestDecisionRequirementByKey(
      String tenantId, String drdKey);

  DecisionRequirementDefinitionRecord getDecisionRequirementByKeyAndVersion(
      String tenantId, String drdKey, int version);

  DmnDecisionRequirementsGraph getRuntime(long decisionRequirementDefinitionId);

  /**
   * 按决策需求定义主键严格递增游标遍历（{@code startAfterId <= 0} 从头扫）。
   *
   * <p>注意：回调收到的 {@link DecisionRequirementDefinitionRecord} 为复用缓冲区实例，若需跨回调保留请自行拷贝。
   */
  void whileDecisionRequirementRecord(
      long startAfterId, BiFunction<Long, DecisionRequirementDefinitionRecord, Boolean> callback);
}
