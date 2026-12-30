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
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.StringType;
import com.anyilanxin.orcheng.store.business.core.types.TenantAwareKeyType;
import com.anyilanxin.orcheng.store.business.modules.secret.ImmutableSecretRepository.SecretListRow;
import com.anyilanxin.orcheng.store.business.modules.secret.record.SecretEntity;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * 密钥域仓储实现：租户前缀 + 密钥名复合键，GLOBAL 列族（引导新分区时随全局数据迁移）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class SecretRepository implements MutableSecretRepository {
  private final StringType tenantIdDbKey;
  private final StringType secretNameDbKey;
  private final TenantAwareKeyType<StringType> secretDbKey;
  private final ColumnFamily<TenantAwareKeyType<StringType>, SecretEntity> secretColumnFamily;
  private final SecretEntity entityDbValue;
  private final SecretRecord recordBuffer;

  public SecretRepository(final KvStore db, final TransactionContext transaction) {
    tenantIdDbKey = new StringType();
    secretNameDbKey = new StringType();
    secretDbKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, secretNameDbKey, TenantAwareKeyType.PlacementType.PREFIX);
    entityDbValue = new SecretEntity();
    recordBuffer = new SecretRecord();
    secretColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.SECRET, transaction, secretDbKey, entityDbValue);
  }

  @Override
  public Optional<SecretRecord> getSecret(final String tenantId, final String secretName) {
    wrapKey(tenantId, secretName);
    entityDbValue.reset();
    return Optional.ofNullable(secretColumnFamily.get(secretDbKey))
        .map(v -> v.unwrap(recordBuffer));
  }

  @Override
  public Optional<SecretRecord> getLiveSecret(final String tenantId, final String secretName) {
    wrapKey(tenantId, secretName);
    entityDbValue.reset();
    final SecretEntity entity = secretColumnFamily.get(secretDbKey);
    return entity == null || entity.getDeleted()
        ? Optional.empty()
        : Optional.of(entity.unwrap(recordBuffer));
  }

  @Override
  public boolean existSecret(final String tenantId, final String secretName) {
    wrapKey(tenantId, secretName);
    entityDbValue.reset();
    final SecretEntity entity = secretColumnFamily.get(secretDbKey);
    return entity != null && !entity.getDeleted();
  }

  @Override
  public SecretListPage listSecrets(
      final String tenantId, final String startAfterName, final int limit) {
    tenantIdDbKey.wrapString(normalizeTenantId(tenantId));
    // 起点键（tenant + afterName）：行存在时首访即游标本行（跳过），不存在则从字典序后继起步
    final var afterDbName = new StringType();
    afterDbName.wrapString(startAfterName == null ? "" : startAfterName);
    final var startKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, afterDbName, TenantAwareKeyType.PlacementType.PREFIX);
    // 收满页后再命中一条即停（nextCursor 有据可依——证明还有下一页）
    final var rows = new ArrayList<SecretListRow>(limit + 1);
    secretColumnFamily.whileEqualPrefix(
        tenantIdDbKey,
        startKey,
        (key, entity) -> {
          // 行投影在回调内完成（entity 是复用缓冲，跨迭代步覆写）——密钥值不出本方法
          final String name = entity.getSecretName();
          if (startAfterName != null && !startAfterName.isEmpty() && name.equals(startAfterName)) {
            return true;
          }
          if (!entity.getDeleted()) {
            rows.add(new SecretListRow(name, entity.getSecretVersion(), entity.getUpdateTime()));
          }
          return rows.size() <= limit;
        });
    return rows.size() <= limit
        ? new SecretListPage(List.copyOf(rows), null)
        : new SecretListPage(List.copyOf(rows.subList(0, limit)), rows.get(limit - 1).secretName());
  }

  @Override
  public boolean deployIfNewer(final SecretRecord record) {
    wrapKey(record.getTenantId(), record.getSecretName());
    entityDbValue.reset();
    final SecretEntity stored = secretColumnFamily.get(secretDbKey);
    if (stored != null && record.getSecretId() <= stored.getSecretId()) {
      return false;
    }
    entityDbValue.wrap(record);
    entityDbValue.setDeleted(false);
    secretColumnFamily.put(secretDbKey, entityDbValue);
    return true;
  }

  @Override
  public boolean deleteIfNewer(final SecretRecord record) {
    wrapKey(record.getTenantId(), record.getSecretName());
    entityDbValue.reset();
    final SecretEntity stored = secretColumnFamily.get(secretDbKey);
    if (stored != null && record.getSecretId() <= stored.getSecretId()) {
      return false;
    }
    entityDbValue.wrap(record);
    entityDbValue.setDeleted(true);
    secretColumnFamily.put(secretDbKey, entityDbValue);
    return true;
  }

  private void wrapKey(final String tenantId, final String secretName) {
    tenantIdDbKey.wrapString(normalizeTenantId(tenantId));
    secretNameDbKey.wrapString(secretName);
  }

  private static String normalizeTenantId(final String tenantId) {
    return tenantId == null || tenantId.isBlank()
        ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
        : tenantId;
  }

  @Override
  public String toString() {
    return "SecretRepository{columnFamily=SECRET}";
  }
}
