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
package com.anyilanxin.orcheng.engine.query.business.compensation;

import java.util.List;

/**
 * 补偿订阅分页查询响应。
 *
 * @param rows 当前页数据行（按订阅 ID 降序）
 * @param nextCursor 下一页游标；无更多数据时为 null
 */
public record CompensationSubscriptionPageVo(List<Row> rows, Long nextCursor) {
  /** 单条补偿订阅行摘要。 */
  public record Row(
      long id,
      long processInstanceId,
      long processDefinitionId,
      String processDefinitionKey,
      long scopeActivityInstanceId,
      long compensableActivityInstanceId,
      String compensableActivityDefinitionKey,
      String compensationHandlerId,
      String handlerType,
      long throwActivityInstanceId,
      long compensationActivityInstanceId,
      long completionSeq,
      boolean waitForCompletion,
      boolean cancelRollback,
      String state,
      String tenantId) {}
}
