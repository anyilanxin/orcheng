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
package com.anyilanxin.orcheng.engine.query.business.stats;

/**
 * 分区级 O(1) 业务统计查询请求体。
 *
 * @param partitionId 目标业务分区 id（定义/模版/开始事件订阅走部署分区 1）
 * @param domain 业务域标识：definition / template / instance / user-task / job / timer /
 *     message-subscription / signal-subscription
 * @author zxuanhong
 * @since 2026.12.0
 */
public record BusinessStatsQueryVo(int partitionId, String domain) {}
