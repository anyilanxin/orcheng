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
package com.anyilanxin.orcheng.engine.query.business.timer;

/**
 * 定时器分页查询请求。
 *
 * @param partitionId 显式业务分区 ID（必须 > 0）
 * @param startEvent true 查开始事件定时（START_EVENT_TIMER），false 查活动/边界定时（TIMER）
 * @param afterId 排他游标（0 表示从最新 ID 起扫）
 * @param limit 每页条数（0 表示默认）
 * @param state 状态过滤（CREATED/TRIGGERED/CANCELED；拒绝 UNKNOW 及非法值）
 * @param timerType 定时类型过滤（DATE/DURATION/CYCLE；拒绝非法值）
 * @param elementType 元素类型过滤（ACTIVITY/BOUNDARY_EVENT/PROCESS_START_EVENT；拒绝 UNKNOW 及非法值）
 * @param definitionKey 流程定义 Key 精确过滤
 * @param tenantId 租户 ID 精确过滤
 * @author zxuanhong
 * @since 2026.12.0
 */
public record TimerQueryVo(
    int partitionId,
    boolean startEvent,
    long afterId,
    int limit,
    String state,
    String timerType,
    String elementType,
    String definitionKey,
    String tenantId) {}
