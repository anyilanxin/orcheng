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
package com.anyilanxin.orcheng.store.business.modules.secret;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import java.util.List;
import java.util.Optional;

/**
 * 密钥域只读仓储接口。
 *
 * <p>返回的 Record 是仓储复用缓冲——字段提取须在调用内完成，跨调用不持有引用。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface ImmutableSecretRepository {

  /** 原始行读取（含墓碑行：deleted=true 也会返回，收敛判断与版本推导用） */
  Optional<SecretRecord> getSecret(final String tenantId, final String secretName);

  /** 活密钥读取（墓碑行视为不存在返回 empty；查询通道取值用），返回复用缓冲须立即消费 */
  Optional<SecretRecord> getLiveSecret(final String tenantId, final String secretName);

  /** 存活判断（墓碑行不算存在） */
  boolean existSecret(final String tenantId, final String secretName);

  /**
   * 租户内活密钥名字典序分页（查询通道列表用）：从字典序大于 startAfterName 的名字起步，最多 limit 条，墓碑跳过。
   * 行在仓储内完成字段投影——密钥值不出本方法（列表契约的结构性保证）。
   *
   * @param tenantId 租户
   * @param startAfterName 分页游标（上一页最后一条密钥名，null/空 表示首页）
   * @param limit 页大小
   * @return 当页行与下一页游标（翻尽为 null）
   */
  SecretListPage listSecrets(final String tenantId, final String startAfterName, final int limit);

  /** 密钥列表行（列表契约：不含密钥值） */
  record SecretListRow(String secretName, int secretVersion, long updateTime) {}

  /** 密钥列表页（rows 当页行，nextCursor 下一页游标——翻尽为 null） */
  record SecretListPage(List<SecretListRow> rows, String nextCursor) {}
}
