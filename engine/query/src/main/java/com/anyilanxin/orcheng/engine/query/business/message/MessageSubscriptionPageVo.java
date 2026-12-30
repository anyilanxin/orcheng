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
package com.anyilanxin.orcheng.engine.query.business.message;

import java.util.List;

/**
 * 消息订阅分页查询响应。
 *
 * @param rows 当前页数据行（按订阅 ID 降序）
 * @param nextCursor 下一页游标；无更多数据时为 null
 * @author zxuanhong
 * @since 2026.12.0
 */
public record MessageSubscriptionPageVo(List<Row> rows, Long nextCursor) {
  /** 单条消息订阅行摘要。 */
  public record Row(
      long id,
      String messageName,
      String messageType,
      String correlationKey,
      boolean interrupting,
      long processDefinitionId,
      String processDefinitionKey,
      long processInstanceId,
      String activityDefinitionKey,
      long activityInstanceId,
      String tenantId) {}
}
