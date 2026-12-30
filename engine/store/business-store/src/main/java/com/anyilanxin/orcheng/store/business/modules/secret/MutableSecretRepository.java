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

/**
 * 密钥域可写仓储接口：收敛写——入 id &gt; 存 id（或无行）才落库。
 *
 * <p>跨分区投递不保序（退避重发+重新寻址），同名密钥的新旧分发可能交错到达；全局资源 标识符单写生成保证 id 单调，按 id 大者收敛使全分区终态一致（含墓碑：墓碑 id 大于晚到 旧部署
 * id 即拒绝复活）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface MutableSecretRepository extends ImmutableSecretRepository {

  /** 收敛部署：入 id 更新才落（墓碑标记清除），返回是否生效 */
  boolean deployIfNewer(final SecretRecord record);

  /** 收敛删除：入 id 更新才落墓碑行（保留 id 防旧部署复活），返回是否生效 */
  boolean deleteIfNewer(final SecretRecord record);
}
