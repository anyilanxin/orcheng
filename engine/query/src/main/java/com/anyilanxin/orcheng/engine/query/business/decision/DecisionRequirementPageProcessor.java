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

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** 决策需求定义分页查询处理器：定义 id 升序有界 cursor 续扫。 */
public final class DecisionRequirementPageProcessor
    implements QueryProcessor<DecisionRequirementQueryVo> {

  @Override
  public String type() {
    return QueryTypes.DECISION_REQUIREMENT_PAGE;
  }

  @Override
  public Class<DecisionRequirementQueryVo> requestType() {
    return DecisionRequirementQueryVo.class;
  }

  @Override
  public Object process(
      final BusinessRepository repository, final DecisionRequirementQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final List<DecisionRequirementPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastId = {0};
    final boolean[] more = {false};
    repository
        .dmnResourceRepository()
        .whileDecisionRequirementRecord(
            query.afterRequirementId(),
            (id, record) -> {
              if (matches(query, record)) {
                if (rows.size() == limit) {
                  more[0] = true;
                  return false;
                }
                rows.add(toRow(id, record));
                lastId[0] = id;
              }
              return true;
            });
    return new DecisionRequirementPageVo(rows, more[0] ? lastId[0] : null);
  }

  private static boolean matches(
      final DecisionRequirementQueryVo query, final DecisionRequirementDefinitionRecord record) {
    return matchesFilter(query.tenantId(), record.getTenantId())
        && matchesFilter(query.requirementKey(), record.getDecisionRequirementDefinitionKey());
  }

  private static DecisionRequirementPageVo.Row toRow(
      final long id, final DecisionRequirementDefinitionRecord record) {
    return new DecisionRequirementPageVo.Row(
        id,
        record.getDecisionRequirementDefinitionKey(),
        record.getDecisionRequirementDefinitionName(),
        record.getDecisionRequirementsVersion(),
        record.getTenantId(),
        record.getDeploymentId(),
        record.getResourceDefinitionName());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
