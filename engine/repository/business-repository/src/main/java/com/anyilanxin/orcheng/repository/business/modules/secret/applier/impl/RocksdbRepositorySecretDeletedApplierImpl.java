/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.repository.business.modules.secret.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.repository.business.BusinessRepository;
import com.anyilanxin.orcheng.repository.business.modules.secret.MutableSecretRepository;
import com.anyilanxin.orcheng.repository.business.modules.secret.applier.RepositorySecretApplier;

/**
 * 密钥删除事件应用器：收敛写墓碑行（保留 id 防晚到旧部署复活）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class RocksdbRepositorySecretDeletedApplierImpl
    implements RepositorySecretApplier<SecretRecord> {

  private final MutableSecretRepository mutable;

  public RocksdbRepositorySecretDeletedApplierImpl(final BusinessRepository repository) {
    mutable = repository.secretRepository();
  }

  @Override
  public SecretLifeCycle valueState() {
    return SecretLifeCycle.DELETED;
  }

  @Override
  public void applyState(final long key, final SecretRecord recordValue) {
    mutable.deleteIfNewer(recordValue);
  }
}
