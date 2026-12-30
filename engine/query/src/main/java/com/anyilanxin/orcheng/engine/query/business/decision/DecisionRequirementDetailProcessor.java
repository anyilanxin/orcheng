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
package com.anyilanxin.orcheng.engine.query.business.decision;

import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.nio.charset.StandardCharsets;

/** 决策需求定义详情查询处理器（固定路由部署分区）。 */
public final class DecisionRequirementDetailProcessor
    implements QueryProcessor<DecisionRequirementDetailQueryVo> {

  @Override
  public String type() {
    return QueryTypes.DECISION_REQUIREMENT_DETAIL;
  }

  @Override
  public Class<DecisionRequirementDetailQueryVo> requestType() {
    return DecisionRequirementDetailQueryVo.class;
  }

  @Override
  public Object process(
      final BusinessRepository repository, final DecisionRequirementDetailQueryVo query) {
    if (query.partitionId() != Protocol.DEPLOYMENT_PARTITION) {
      throw new IllegalArgumentException(
          "决策需求定义查询分区必须为部署分区 " + Protocol.DEPLOYMENT_PARTITION + ": " + query.partitionId());
    }
    final DecisionRequirementDefinitionRecord record =
        repository
            .dmnResourceRepository()
            .getDecisionRequirement(query.decisionRequirementDefinitionId());
    if (record == null) {
      throw new IllegalStateException("决策需求定义不存在: " + query.decisionRequirementDefinitionId());
    }
    return new DecisionRequirementDetailVo(
        query.decisionRequirementDefinitionId(),
        record.getDecisionRequirementDefinitionKey(),
        record.getDecisionRequirementDefinitionName(),
        record.getDecisionRequirementsVersion(),
        record.getTenantId(),
        record.getDeploymentId(),
        record.getResourceDefinitionName(),
        new String(record.getResource(), StandardCharsets.UTF_8));
  }
}
