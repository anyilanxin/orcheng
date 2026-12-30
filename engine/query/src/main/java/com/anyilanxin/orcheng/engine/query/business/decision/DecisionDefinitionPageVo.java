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

import com.anyilanxin.orcheng.engine.query.PagedResult;
import java.util.List;

/** 决策定义分页查询响应。 */
public record DecisionDefinitionPageVo(List<Row> rows, Long nextCursor) implements PagedResult {

  @Override
  public boolean isEmpty() {
    return rows == null || rows.isEmpty();
  }

  public record Row(
      long id,
      String key,
      String name,
      int version,
      String versionTag,
      long decisionRequirementDefinitionId,
      String decisionRequirementDefinitionKey,
      String tenantId,
      long deploymentId,
      int historyTimeToLive) {}
}
