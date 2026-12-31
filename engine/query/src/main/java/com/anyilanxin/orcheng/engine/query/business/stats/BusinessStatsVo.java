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

import java.util.List;
import java.util.Map;

/**
 * 分区级 O(1) 本地业务统计响应体（按本分区分片 + 代理分片汇总）。
 *
 * @param domain 业务域标识
 * @param partitionId 统计来源分区 id
 * @param shardIds 参与本次汇总的分片 id 列表（本分区分片 + 代理分片；部署本地域为全局分片 id）
 * @param total 当前域主总数
 * @param groups 分组计数（如 running/completed、startEvent/activity、total/latestKeys）
 * @param states 按分组细分的枚举状态/类型计数（仅含 > 0 项）
 * @author zxuanhong
 * @since 2026.12.0
 */
public record BusinessStatsVo(
    String domain,
    int partitionId,
    List<Integer> shardIds,
    long total,
    Map<String, Long> groups,
    Map<String, Map<String, Long>> states) {}
