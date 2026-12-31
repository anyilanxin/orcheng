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
package com.anyilanxin.orcheng.store.business.modules.timer;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KeyValuePairVisitor;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.*;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.record.TimerEntity;
import java.util.function.BiFunction;
import java.util.function.LongPredicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 定时器域仓储实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class TimerEventRepository implements MutableTimerEventRepository, RockShardDataSplit {
  private static final Logger LOG = LoggerFactory.getLogger(TimerEventRepository.class);
  private final TimerEventRecord recordBuffer;
  private final LongType timerIdDbKey;
  private final LongType startTimerCheckIdDbKey;
  private final TimerEntity entityDbValue;
  private final ColumnFamily<LongType, TimerEntity> timerColumnFamily;
  private final ColumnFamily<LongType, TimerEntity> startTimerColumnFamily;
  private final ColumnFamily<LongType, TimerEntity> startTimerCheckColumnFamily;

  private final LongType dueDateDbKey;
  private final CompositeKeyType<LongType, LongType> dueDateTimerIdDbCompositeKey;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      dueDateTimerIdColumnFamily;

  // start timer event
  private final StringType tenantIdDbKey;
  private final StringType processDefinitionKeyDbKey;
  private final CompositeKeyType<StringType, LongType> processDefinitionKeyTimerIdDbCompositeKey;
  private final TenantAwareKeyType<CompositeKeyType<StringType, LongType>>
      processDefinitionKeyTimerIdDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, LongType>>, NilType>
      startTimerEventColumnFamily;
  private final TenantAwareKeyType<StringType> processDefinitionKeyPrefixQueryKey;

  private final LongType activityInstanceDbKey;
  private final CompositeKeyType<LongType, LongType> activityInstanceTimerIdDbCompositeKey;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      activityTimerColumnFamily;
  private final MutableBusinessStatsRepository stats;
  private long nextDueDate;

  public TimerEventRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    this(db, transaction, splitRegister, new BusinessStatsRepository(db, transaction));
  }

  public TimerEventRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    splitRegister.register(this);
    recordBuffer = new TimerEventRecord();
    timerIdDbKey = new LongType();
    startTimerCheckIdDbKey = new LongType();
    entityDbValue = new TimerEntity();
    timerColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TIMER, transaction, timerIdDbKey, entityDbValue);
    startTimerColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.START_EVENT_TIMER,
            transaction,
            timerIdDbKey,
            entityDbValue);
    // 独立 key 实例供 isStartTimer 在 scanDueDateIndex 迭代回调内安全点查，避免篡改复合键共享的 timerIdDbKey
    startTimerCheckColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.START_EVENT_TIMER,
            transaction,
            startTimerCheckIdDbKey,
            new TimerEntity());

    dueDateDbKey = new LongType();
    dueDateTimerIdDbCompositeKey = new CompositeKeyType<>(dueDateDbKey, timerIdDbKey);
    dueDateTimerIdColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TIMER_DUE_DATE,
            transaction,
            dueDateTimerIdDbCompositeKey,
            NilType.INSTANCE);

    tenantIdDbKey = new StringType();
    processDefinitionKeyDbKey = new StringType();
    processDefinitionKeyTimerIdDbCompositeKey =
        new CompositeKeyType<>(processDefinitionKeyDbKey, timerIdDbKey);
    processDefinitionKeyTimerIdDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            processDefinitionKeyTimerIdDbCompositeKey,
            TenantAwareKeyType.PlacementType.PREFIX);
    startTimerEventColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TIMER_START_EVENT,
            transaction,
            processDefinitionKeyTimerIdDbTenantAwareKey,
            NilType.INSTANCE);
    processDefinitionKeyPrefixQueryKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, processDefinitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);

    activityInstanceDbKey = new LongType();
    activityInstanceTimerIdDbCompositeKey =
        new CompositeKeyType<>(activityInstanceDbKey, timerIdDbKey);
    activityTimerColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TIMER_ACTIVITY,
            transaction,
            activityInstanceTimerIdDbCompositeKey,
            NilType.INSTANCE);
  }

  @Override
  public void delete(final long key) {
    timerIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (timerColumnFamily.get(timerIdDbKey) != null) {
      final TimerState oldState = entityDbValue.getState();
      dueDateDbKey.wrapLong(entityDbValue.getDueDate());
      dueDateTimerIdColumnFamily.delete(dueDateTimerIdDbCompositeKey);
      final TimerElementType timerElementType = entityDbValue.getTimerElementType();
      if (timerElementType == TimerElementType.ACTIVITY
          || timerElementType == TimerElementType.BOUNDARY_EVENT
          || timerElementType == TimerElementType.EVENT_SUB_PROCESS) {
        activityInstanceDbKey.wrapLong(entityDbValue.getActivityInstanceId());
        activityTimerColumnFamily.delete(activityInstanceTimerIdDbCompositeKey);
      }
      timerColumnFamily.delete(timerIdDbKey);
      stats.onDelete(Protocol.decodeShardId(key), BusinessStatsDomain.TIMER_ACTIVITY, oldState);
      return;
    }
    entityDbValue.reset();
    if (startTimerColumnFamily.get(timerIdDbKey) != null) {
      final TimerState oldState = entityDbValue.getState();
      dueDateDbKey.wrapLong(entityDbValue.getDueDate());
      dueDateTimerIdColumnFamily.delete(dueDateTimerIdDbCompositeKey);
      tenantIdDbKey.wrapString(entityDbValue.getTenantId());
      processDefinitionKeyDbKey.wrapString(entityDbValue.getProcessDefinitionKey());
      startTimerEventColumnFamily.delete(processDefinitionKeyTimerIdDbTenantAwareKey);
      startTimerColumnFamily.delete(timerIdDbKey);
      stats.onDelete(Protocol.decodeShardId(key), BusinessStatsDomain.TIMER_START, oldState);
    }
  }

  @Override
  public void save(final long key, final TimerEventRecord record) {
    timerIdDbKey.wrapLong(key);
    final int shardId = Protocol.decodeShardId(key);
    final TimerElementType timerElementType = record.getTimerElementType();
    if (timerElementType == TimerElementType.PROCESS_START_EVENT) {
      entityDbValue.reset();
      final TimerEntity existing = startTimerColumnFamily.get(timerIdDbKey);
      final TimerState oldState = existing != null ? existing.getState() : null;
      entityDbValue.reset();
      entityDbValue.wrap(record);
      startTimerColumnFamily.put(timerIdDbKey, entityDbValue);
      dueDateDbKey.wrapLong(entityDbValue.getDueDate());
      dueDateTimerIdColumnFamily.put(dueDateTimerIdDbCompositeKey, NilType.INSTANCE);
      tenantIdDbKey.wrapString(entityDbValue.getTenantId());
      processDefinitionKeyDbKey.wrapString(entityDbValue.getProcessDefinitionKey());
      startTimerEventColumnFamily.put(
          processDefinitionKeyTimerIdDbTenantAwareKey, NilType.INSTANCE);
      if (existing == null) {
        stats.onInsert(shardId, BusinessStatsDomain.TIMER_START, record.getState());
      } else {
        stats.onStateChange(shardId, BusinessStatsDomain.TIMER_START, oldState, record.getState());
      }
    } else {
      entityDbValue.reset();
      final TimerEntity existing = timerColumnFamily.get(timerIdDbKey);
      final TimerState oldState = existing != null ? existing.getState() : null;
      entityDbValue.reset();
      entityDbValue.wrap(record);
      timerColumnFamily.put(timerIdDbKey, entityDbValue);
      dueDateDbKey.wrapLong(entityDbValue.getDueDate());
      dueDateTimerIdColumnFamily.put(dueDateTimerIdDbCompositeKey, NilType.INSTANCE);
      if (timerElementType == TimerElementType.ACTIVITY
          || timerElementType == TimerElementType.BOUNDARY_EVENT
          || timerElementType == TimerElementType.EVENT_SUB_PROCESS) {
        activityInstanceDbKey.wrapLong(entityDbValue.getActivityInstanceId());
        activityTimerColumnFamily.put(activityInstanceTimerIdDbCompositeKey, NilType.INSTANCE);
      }
      if (existing == null) {
        stats.onInsert(shardId, BusinessStatsDomain.TIMER_ACTIVITY, record.getState());
      } else {
        stats.onStateChange(
            shardId, BusinessStatsDomain.TIMER_ACTIVITY, oldState, record.getState());
      }
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    timerColumnFamily.forEach((_, _) -> {
      if (check(timerIdDbKey.getValue(), shardId)) {
        visitor.visit(
            writeKey(timerIdDbKey, BusinessRepositoryColumnFamilies.TIMER),
            writeValue(entityDbValue));

        // save() 写入的到期时间索引
        dueDateDbKey.wrapLong(entityDbValue.getDueDate());
        visitor.visit(
            writeKey(dueDateTimerIdDbCompositeKey, BusinessRepositoryColumnFamilies.TIMER_DUE_DATE),
            writeValue(NilType.INSTANCE));

        // save() 按定时器类型写入的二级索引
        final TimerElementType timerElementType = entityDbValue.getTimerElementType();
        if (timerElementType == TimerElementType.ACTIVITY
            || timerElementType == TimerElementType.BOUNDARY_EVENT
            || timerElementType == TimerElementType.EVENT_SUB_PROCESS) {
          activityInstanceDbKey.wrapLong(entityDbValue.getActivityInstanceId());
          visitor.visit(
              writeKey(
                  activityInstanceTimerIdDbCompositeKey,
                  BusinessRepositoryColumnFamilies.TIMER_ACTIVITY),
              writeValue(NilType.INSTANCE));
        }
      }
    });

    startTimerColumnFamily.forEach((_, _) -> {
      if (check(timerIdDbKey.getValue(), shardId)) {
        visitor.visit(
            writeKey(timerIdDbKey, BusinessRepositoryColumnFamilies.START_EVENT_TIMER),
            writeValue(entityDbValue));

        // save() 写入的到期时间索引
        dueDateDbKey.wrapLong(entityDbValue.getDueDate());
        visitor.visit(
            writeKey(dueDateTimerIdDbCompositeKey, BusinessRepositoryColumnFamilies.TIMER_DUE_DATE),
            writeValue(NilType.INSTANCE));

        tenantIdDbKey.wrapString(entityDbValue.getTenantId());
        processDefinitionKeyDbKey.wrapString(entityDbValue.getProcessDefinitionKey());
        visitor.visit(
            writeKey(
                processDefinitionKeyTimerIdDbTenantAwareKey,
                BusinessRepositoryColumnFamilies.TIMER_START_EVENT),
            writeValue(NilType.INSTANCE));
      }
    });
  }

  @Override
  public void update(final long key, final TimerEventRecord record) {
    delete(key);
    save(key, record);
  }

  @Override
  public TimerEventRecord query(final long key) {
    timerIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (timerColumnFamily.get(timerIdDbKey) != null) {
      return entityDbValue.unwrap(recordBuffer);
    }
    entityDbValue.reset();
    if (startTimerColumnFamily.get(timerIdDbKey) != null) {
      return entityDbValue.unwrap(recordBuffer);
    }
    return null;
  }

  @Override
  public TimerEventRecord queryStartTimer(final long key) {
    timerIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (startTimerColumnFamily.get(timerIdDbKey) != null) {
      return entityDbValue.unwrap(recordBuffer);
    }
    return null;
  }

  @Override
  public boolean isStartTimer(final long key) {
    startTimerCheckIdDbKey.wrapLong(key);
    return startTimerCheckColumnFamily.exists(startTimerCheckIdDbKey);
  }

  @Override
  public void forEachStartTimer(final TimerVisitor visitor) {
    startTimerColumnFamily.whileTrue((_, value) -> visitor.visit(value.unwrap(recordBuffer)));
  }

  @Override
  public void forEachActivityTimer(final TimerVisitor visitor) {
    timerColumnFamily.whileTrue((_, value) -> visitor.visit(value.unwrap(recordBuffer)));
  }

  @Override
  public void whileStartRecordReverse(
      final long startAfterId, final BiFunction<Long, TimerEventRecord, Boolean> callback) {
    if (startAfterId > 0) {
      timerIdDbKey.wrapLong(startAfterId);
      startTimerColumnFamily.whileTrueReverse(
          timerIdDbKey, (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      startTimerColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public void whileActivityRecordReverse(
      final long startAfterId, final BiFunction<Long, TimerEventRecord, Boolean> callback) {
    if (startAfterId > 0) {
      timerIdDbKey.wrapLong(startAfterId);
      timerColumnFamily.whileTrueReverse(
          timerIdDbKey, (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      timerColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public Long processTimersWithDueDateBefore(
      final long timestamp, final TimerVisitor timerVisitor) {
    return processTimersWithDueDateBefore(timestamp, _ -> false, timerVisitor);
  }

  @Override
  public Long processTimersWithDueDateBefore(
      final long timestamp,
      final LongPredicate shouldStopBeforeRead,
      final TimerVisitor timerVisitor) {
    return processTimersWithDueDateBefore(timestamp, -1L, shouldStopBeforeRead, timerVisitor);
  }

  @Override
  public Long processTimersWithDueDateBefore(
      final long timestamp,
      final long startDueDate,
      final LongPredicate shouldStopBeforeRead,
      final TimerVisitor timerVisitor) {
    nextDueDate = -1L;
    final KeyValuePairVisitor<CompositeKeyType<LongType, LongType>, NilType> visitor =
        (key, _) -> {
          final var dueDate = key.getFirst().getValue();
          final var timerId = key.getSecond();
          boolean consumed = false;
          if (dueDate <= timestamp && !shouldStopBeforeRead.test(timerId.getValue())) {
            timerIdDbKey.wrapLong(timerId.getValue());
            entityDbValue.reset();
            if (timerColumnFamily.get(timerIdDbKey) == null) {
              entityDbValue.reset();
              if (startTimerColumnFamily.get(timerIdDbKey) == null) {
                return true;
              }
            }
            consumed = timerVisitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          if (!consumed) {
            nextDueDate = dueDate;
          }
          return consumed;
        };
    if (startDueDate >= 0) {
      // 从已知存活下界 seek，避免每轮线性跳过 memtable 头部已删除的 tombstone
      dueDateDbKey.wrapLong(startDueDate);
      timerIdDbKey.wrapLong(0L);
      dueDateTimerIdColumnFamily.whileTrue(dueDateTimerIdDbCompositeKey, visitor);
    } else {
      dueDateTimerIdColumnFamily.whileTrue(visitor);
    }
    LOG.trace("nextDueDate: {}", nextDueDate);
    return nextDueDate;
  }

  @Override
  public long scanDueDateIndex(
      final long upperBoundDueDate, final long startDueDate, final TimerIndexVisitor visitor) {
    nextDueDate = -1L;
    final KeyValuePairVisitor<CompositeKeyType<LongType, LongType>, NilType> pairVisitor =
        (key, _) -> {
          final long dueDate = key.getFirst().getValue();
          if (dueDate > upperBoundDueDate) {
            nextDueDate = dueDate;
            return false;
          }
          final long timerId = key.getSecond().getValue();
          if (!visitor.visit(dueDate, timerId)) {
            nextDueDate = dueDate;
            return false;
          }
          return true;
        };
    if (startDueDate >= 0) {
      dueDateDbKey.wrapLong(startDueDate);
      timerIdDbKey.wrapLong(0L);
      dueDateTimerIdColumnFamily.whileTrue(dueDateTimerIdDbCompositeKey, pairVisitor);
    } else {
      dueDateTimerIdColumnFamily.whileTrue(pairVisitor);
    }
    return nextDueDate;
  }

  @Override
  public void visitorStartTimerByTenantAndProcessDefinitionKey(
      final String tenantId, final String processDefinitionKey, final TimerVisitor visitor) {
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processDefinitionKey);
    startTimerEventColumnFamily.whileEqualPrefix(
        processDefinitionKeyPrefixQueryKey,
        (_, _) -> {
          entityDbValue.reset();
          if (startTimerColumnFamily.get(timerIdDbKey) != null) {
            return visitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          return true;
        });
  }

  @Override
  public void visitorActivityTimerByActivityInstanceId(
      final long activityInstanceId, final TimerVisitor visitor) {
    activityInstanceDbKey.wrapLong(activityInstanceId);
    activityTimerColumnFamily.whileEqualPrefix(
        activityInstanceDbKey,
        (_, _) -> {
          entityDbValue.reset();
          if (timerColumnFamily.get(timerIdDbKey) != null) {
            return visitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          return true;
        });
  }
}
