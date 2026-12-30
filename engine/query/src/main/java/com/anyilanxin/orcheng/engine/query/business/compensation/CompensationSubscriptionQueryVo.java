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

/**
 * 补偿订阅分页查询请求。
 *
 * @param partitionId 分区 ID（显式业务分区）
 * @param afterId 排他游标（0 表示从最新 ID 起扫）
 * @param limit 每页条数（0 表示默认）
 * @param processInstanceId 流程实例 ID 精确过滤（0 或负数不过滤）
 * @param scopeActivityInstanceId 作用域活动实例 ID 精确过滤（0 或负数不过滤）
 * @param compensableActivityDefinitionKey 可补偿活动定义 Key 精确过滤（可选）
 * @param handlerType 处理器类型精确过滤（可选）
 * @param tenantId 租户 ID 精确过滤（可选）
 */
public record CompensationSubscriptionQueryVo(
    int partitionId,
    long afterId,
    int limit,
    long processInstanceId,
    long scopeActivityInstanceId,
    String compensableActivityDefinitionKey,
    String handlerType,
    String tenantId) {}
