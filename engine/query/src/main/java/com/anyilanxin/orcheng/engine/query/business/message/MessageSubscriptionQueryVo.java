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

/**
 * 消息订阅分页查询请求。
 *
 * @param partitionId 分区 ID（startEvent=true 时为部署分区 1，false 时为显式业务分区）
 * @param startEvent true 查开始事件消息（全局列族），false 查活动/边界消息（本地列族）
 * @param afterId 排他游标（0 表示从最新 ID 起扫）
 * @param limit 每页条数（0 表示默认）
 * @param messageName 消息名称精确过滤
 * @param correlationKey 关联键精确过滤（仅 startEvent=false 生效）
 * @param definitionKey 流程定义 Key 精确过滤
 * @param tenantId 租户 ID 精确过滤
 * @author zxuanhong
 * @since 2026.12.0
 */
public record MessageSubscriptionQueryVo(
    int partitionId,
    boolean startEvent,
    long afterId,
    int limit,
    String messageName,
    String correlationKey,
    String definitionKey,
    String tenantId) {}
