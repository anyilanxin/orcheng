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
package com.anyilanxin.orcheng.store.business.modules.key;

import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.IntType;
import com.anyilanxin.orcheng.store.business.modules.key.record.NextValue;

/**
 * key 生成域仓储实现：自增键的分配。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class KeyGeneratorRepository
    implements MutableKeyGeneratorRepository, RockShardDataSplit {
  private static final long INITIAL_VALUE = 0;
  private final ColumnFamily<IntType, NextValue> nextValueColumnFamily;
  private final IntType nextValueDbKey;
  private final NextValue nextValue = new NextValue();

  public KeyGeneratorRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    splitRegister.register(this);
    nextValueDbKey = new IntType();
    nextValueColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.KEY, transaction, nextValueDbKey, nextValue);
  }

  @Override
  public long nextKey(final int shardId) {
    nextValueDbKey.wrapInt(shardId);
    final long previousKey = getCurrentValue(shardId);
    final long nextKey = previousKey + 1;
    nextValue.set(nextKey);
    nextValueColumnFamily.put(nextValueDbKey, nextValue);
    return nextKey;
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    // key 即分片 id 的直映射列族: nextKey()/setKeyIfHigher() 写入
    nextValueColumnFamily.forEach(
        (_, _) -> {
          if (nextValueDbKey.getValue() == shardId) {
            visitor.visit(
                writeKey(nextValueDbKey, BusinessRepositoryColumnFamilies.KEY),
                writeValue(nextValue));
          }
        });
  }

  private long getCurrentValue(final int shardId) {
    final NextValue readValue = nextValueColumnFamily.get(nextValueDbKey);
    long currentValue = Protocol.encodeShardId(shardId, INITIAL_VALUE);
    if (readValue != null) {
      currentValue = readValue.get();
    }
    return currentValue;
  }

  @Override
  public void setKeyIfHigher(final long key) {
    final int shardId = Protocol.decodeShardId(key);
    nextValueDbKey.wrapInt(shardId);
    final var currentKey = getCurrentValue(shardId);
    if (key > currentKey) {
      nextValueDbKey.wrapInt(shardId);
      nextValue.set(currentKey);
      nextValueColumnFamily.put(nextValueDbKey, nextValue);
      nextValueDbKey.wrapInt(shardId);
      nextValue.set(key);
      nextValueColumnFamily.put(nextValueDbKey, nextValue);
    }
  }
}
