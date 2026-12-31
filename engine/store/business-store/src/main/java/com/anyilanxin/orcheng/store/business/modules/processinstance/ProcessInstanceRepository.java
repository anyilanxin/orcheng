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
package com.anyilanxin.orcheng.store.business.modules.processinstance;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.IntType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.modules.processinstance.record.ProcessInstanceRecordEntity;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import java.util.function.BiFunction;

/**
 * 流程实例域仓储实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ProcessInstanceRepository
    implements MutableProcessInstanceRepository, RockShardDataSplit {
  private final LongType processInstanceIdDbKey;
  private final ColumnFamily<LongType, ProcessInstanceRecordEntity> processInstanceColumnFamily;
  private final ProcessInstanceRecordEntity entityDbValue;
  private final ProcessInstanceRecord recordBuffer;

  private final IntType sequenceCounterDbValue;
  private final ColumnFamily<LongType, IntType> processInstanceSequenceCounterColumnFamily;
  private final MutableBusinessStatsRepository stats;

  public ProcessInstanceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    this(db, transaction, splitRegister, new BusinessStatsRepository(db, transaction));
  }

  public ProcessInstanceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    splitRegister.register(this);
    processInstanceIdDbKey = new LongType();
    entityDbValue = new ProcessInstanceRecordEntity();
    recordBuffer = new ProcessInstanceRecord();
    processInstanceColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.PROCESS_INSTANCE,
            transaction,
            processInstanceIdDbKey,
            entityDbValue);

    sequenceCounterDbValue = new IntType();
    processInstanceSequenceCounterColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.EXECUTION_INSTANCE_SEQUENCE_COUNTER,
            transaction,
            processInstanceIdDbKey,
            sequenceCounterDbValue);
  }

  @Override
  public void delete(final long key) {
    processInstanceIdDbKey.wrapLong(key);
    entityDbValue.reset();
    final ProcessInstanceRecordEntity existing =
        processInstanceColumnFamily.get(processInstanceIdDbKey);
    if (existing != null) {
      final ProcessInstanceState oldState = existing.getState();
      processInstanceColumnFamily.delete(processInstanceIdDbKey);
      stats.onDelete(
          Protocol.decodeShardId(key), BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, oldState);
    }
    processInstanceSequenceCounterColumnFamily.delete(processInstanceIdDbKey);
  }

  @Override
  public void save(final long key, final ProcessInstanceRecord record) {
    upsert(key, record);
  }

  @Override
  public void update(final long key, final ProcessInstanceRecord record) {
    upsert(key, record);
  }

  private void upsert(final long key, final ProcessInstanceRecord record) {
    processInstanceIdDbKey.wrapLong(key);
    entityDbValue.reset();
    final ProcessInstanceRecordEntity existing =
        processInstanceColumnFamily.get(processInstanceIdDbKey);
    final ProcessInstanceState oldState = existing != null ? existing.getState() : null;
    entityDbValue.reset();
    entityDbValue.wrap(record);
    processInstanceColumnFamily.put(processInstanceIdDbKey, entityDbValue);
    final int shardId = Protocol.decodeShardId(key);
    if (existing == null) {
      stats.onInsert(shardId, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, record.getState());
    } else {
      stats.onStateChange(
          shardId, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, oldState, record.getState());
    }
  }

  @Override
  public ProcessInstanceRecord getRecord(final long key) {
    processInstanceIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (processInstanceColumnFamily.get(processInstanceIdDbKey) != null) {
      return entityDbValue.unwrap(recordBuffer);
    }
    return null;
  }

  @Override
  public void whileRecordReverse(
      final long startAfterId, final BiFunction<Long, ProcessInstanceRecord, Boolean> callback) {
    if (startAfterId > 0) {
      processInstanceIdDbKey.wrapLong(startAfterId);
      processInstanceColumnFamily.whileTrueReverse(
          processInstanceIdDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      processInstanceColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    processInstanceColumnFamily.forEach((_, _) -> {
      if (check(processInstanceIdDbKey.getValue(), shardId)) {
        visitor.visit(
            writeKey(processInstanceIdDbKey, BusinessRepositoryColumnFamilies.PROCESS_INSTANCE),
            writeValue(entityDbValue));

        // getSequenceCounter() 写入的序列号行(键同为流程实例 id, 随资源迁移)
        if (processInstanceSequenceCounterColumnFamily.get(processInstanceIdDbKey) != null) {
          visitor.visit(
              writeKey(
                  processInstanceIdDbKey,
                  BusinessRepositoryColumnFamilies.EXECUTION_INSTANCE_SEQUENCE_COUNTER),
              writeValue(sequenceCounterDbValue));
        }
      }
    });
  }

  @Override
  public int getSequenceCounter(final long key) {
    processInstanceIdDbKey.wrapLong(key);
    if (processInstanceSequenceCounterColumnFamily.get(processInstanceIdDbKey) == null) {
      sequenceCounterDbValue.wrapInt(0);
    } else {
      sequenceCounterDbValue.wrapInt(sequenceCounterDbValue.getValue() + 1);
    }
    processInstanceSequenceCounterColumnFamily.put(processInstanceIdDbKey, sequenceCounterDbValue);
    return sequenceCounterDbValue.getValue();
  }
}
