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

/**
 * 决策需求定义分页查询请求。
 *
 * @param partitionId 目标分区（任意分区可执行）
 * @param afterRequirementId cursor：上一页最后一条 DRD id，0 表示首页
 * @param limit 页大小，0 取默认 50，上限 200，超上限直接抛异常
 * @param tenantId 可选等值过滤（null 或空串为不过滤）
 * @param requirementKey 可选等值过滤（null 或空串为不过滤）
 */
public record DecisionRequirementQueryVo(
    int partitionId, long afterRequirementId, int limit, String tenantId, String requirementKey) {}
