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
package com.anyilanxin.orcheng.store.business.modules.batch;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.modules.batch.record.BatchEntity;
import java.util.Optional;

/**
 * 批量域仓储实现：流程实例批量操作的登记与查询。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BatchRepository implements MutableBatchRepository, RockShardDataSplit {
  private final LongType batchIdDbKey;
  private final ProcessInstanceBatchRecord recordBuffer;
  private final ColumnFamily<LongType, BatchEntity> batchColumnFamily;
  private final BatchEntity entityDbValue;

  public BatchRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    splitRegister.register(this);
    batchIdDbKey = new LongType();
    recordBuffer = new ProcessInstanceBatchRecord();
    entityDbValue = new BatchEntity();
    batchColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.BATCH, transaction, batchIdDbKey, entityDbValue);
  }

  @Override
  public void delete(final long key) {
    batchIdDbKey.wrapLong(key);
    batchColumnFamily.delete(batchIdDbKey);
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    batchColumnFamily.forEach(
        (_, _) -> {
          if (check(batchIdDbKey.getValue(), shardId)) {
            visitor.visit(
                writeKey(batchIdDbKey, BusinessRepositoryColumnFamilies.BATCH),
                writeValue(entityDbValue));
          }
        });
  }

  @Override
  public void saveOrUpdate(final long key, final ProcessInstanceBatchRecord record) {
    batchIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    batchColumnFamily.put(batchIdDbKey, entityDbValue);
  }

  @Override
  public Optional<ProcessInstanceBatchRecord> query(final long key) {
    batchIdDbKey.wrapLong(key);
    return Optional.ofNullable(batchColumnFamily.get(batchIdDbKey))
        .map(v -> v.unwrap(recordBuffer));
  }
}
