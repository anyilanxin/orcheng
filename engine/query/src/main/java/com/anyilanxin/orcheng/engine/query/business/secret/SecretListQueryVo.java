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
package com.anyilanxin.orcheng.engine.query.business.secret;

/**
 * 密钥列表查询请求（列表契约：响应不含密钥值）。
 *
 * @param partitionId 目标分区（任意分区——密钥经分发全分区可得，消费方随机选）
 * @param tenantId 租户
 * @param afterSecretName 分页游标（上一页最后一条密钥名，null 表示首页）
 * @param limit 页大小
 * @author zxuanhong
 * @since 2026.12.1
 */
public record SecretListQueryVo(
    int partitionId, String tenantId, String afterSecretName, int limit) {}
