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
 * 密钥取值查询请求（runtime 连接器变量替换取值用）。
 *
 * @param partitionId 目标分区（任意分区——密钥经分发全分区可得，消费方随机选）
 * @param tenantId 租户
 * @param secretName 密钥名
 * @author zxuanhong
 * @since 2026.12.1
 */
public record SecretGetQueryVo(int partitionId, String tenantId, String secretName) {}
