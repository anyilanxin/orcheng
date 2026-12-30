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
 * 密钥取值查询响应（found=false 表示密钥不存在或已删除，value 为空——消费方回 null 走 provider 链下一环）。
 *
 * @param found 密钥存在
 * @param secretName 密钥名（排障回显）
 * @param secretValue 密钥值
 * @param secretVersion 版本号（排障回显）
 * @author zxuanhong
 * @since 2026.12.1
 */
public record SecretGetVo(
    boolean found, String secretName, String secretValue, int secretVersion) {}
