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
package com.anyilanxin.orcheng.store.business.modules.compensation;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.core.types.NilType;
import com.anyilanxin.orcheng.store.business.modules.compensation.record.CompensationSubscriptionEntity;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

/**
 * 补偿订阅 RocksDB 仓储实现：
 *
 * <ul>
 *   <li>主表 {@code COMPENSATION_SUBSCRIPTION}：{@code subscriptionId ->
 *       CompensationSubscriptionEntity}；
 *   <li>LIFO 逆序索引 {@code COMPENSATION_SUBSCRIPTION_SCOPE_INDEX}：{@code (scopeActivityInstanceId,
 *       Long.MAX_VALUE - completionSeq, subscriptionId) -> Nil}，prefix seek 首条即栈顶，O(1) 定位防 OOM；
 *   <li>清理索引 {@code COMPENSATION_SUBSCRIPTION_PROCESS_INSTANCE_INDEX}：{@code (processInstanceId,
 *       subscriptionId) -> Nil}，支撑根流程终态有界分批清理。
 * </ul>
 */
public class CompensationEventRepository
    implements MutableCompensationEventRepository, RockShardDataSplit {
  private final LongType subscriptionIdDbKey;
  private final LongType scopeIdDbKey;
  private final LongType invertedSeqDbKey;
  private final LongType processInstanceIdDbKey;
  private final LongType handlerActivityIdDbKey;
  private final LongType handlerSubscriptionIdDbValue;
  private final CompensationSubscriptionEntity entityDbValue;
  private final CompensationSubscriptionRecord recordBuffer;

  private final CompositeKeyType<LongType, LongType> seqAndSubscriptionKey;
  private final CompositeKeyType<LongType, CompositeKeyType<LongType, LongType>> scopeIndexKey;
  private final CompositeKeyType<LongType, LongType> processInstanceIndexKey;

  private final ColumnFamily<LongType, CompensationSubscriptionEntity> subscriptionColumnFamily;
  private final ColumnFamily<
          CompositeKeyType<LongType, CompositeKeyType<LongType, LongType>>, NilType>
      scopeIndexColumnFamily;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      processInstanceIndexColumnFamily;
  private final ColumnFamily<LongType, LongType> handlerIndexColumnFamily;

  public CompensationEventRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    splitRegister.register(this);
    subscriptionIdDbKey = new LongType();
    scopeIdDbKey = new LongType();
    invertedSeqDbKey = new LongType();
    processInstanceIdDbKey = new LongType();
    handlerActivityIdDbKey = new LongType();
    handlerSubscriptionIdDbValue = new LongType();
    entityDbValue = new CompensationSubscriptionEntity();
    recordBuffer = new CompensationSubscriptionRecord();

    seqAndSubscriptionKey = new CompositeKeyType<>(invertedSeqDbKey, subscriptionIdDbKey);
    scopeIndexKey = new CompositeKeyType<>(scopeIdDbKey, seqAndSubscriptionKey);
    processInstanceIndexKey = new CompositeKeyType<>(processInstanceIdDbKey, subscriptionIdDbKey);

    subscriptionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION,
            transaction,
            subscriptionIdDbKey,
            entityDbValue);
    scopeIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION_SCOPE_INDEX,
            transaction,
            scopeIndexKey,
            NilType.INSTANCE);
    processInstanceIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION_PROCESS_INSTANCE_INDEX,
            transaction,
            processInstanceIndexKey,
            NilType.INSTANCE);
    handlerIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION_HANDLER_INDEX,
            transaction,
            handlerActivityIdDbKey,
            handlerSubscriptionIdDbValue);
  }

  private static long invertSeq(final long completionSeq) {
    return Long.MAX_VALUE - Math.max(0L, completionSeq);
  }

  @Override
  public void save(final long key, final CompensationSubscriptionRecord record) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    subscriptionColumnFamily.put(subscriptionIdDbKey, entityDbValue);

    scopeIdDbKey.wrapLong(record.getScopeActivityInstanceId());
    invertedSeqDbKey.wrapLong(invertSeq(record.getCompletionSeq()));
    scopeIndexColumnFamily.put(scopeIndexKey, NilType.INSTANCE);

    processInstanceIdDbKey.wrapLong(record.getProcessInstanceId());
    processInstanceIndexColumnFamily.put(processInstanceIndexKey, NilType.INSTANCE);

    if (record.getState() == CompensationSubscriptionLifeCycle.TRIGGERED
        && record.getCompensationActivityInstanceId() > 0) {
      handlerActivityIdDbKey.wrapLong(record.getCompensationActivityInstanceId());
      handlerSubscriptionIdDbValue.wrapLong(key);
      handlerIndexColumnFamily.put(handlerActivityIdDbKey, handlerSubscriptionIdDbValue);
    }
  }

  @Override
  public void update(final long key, final CompensationSubscriptionRecord record) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null
        && entityDbValue.getState() == CompensationSubscriptionLifeCycle.TRIGGERED
        && entityDbValue.getCompensationActivityInstanceId() > 0) {
      final long oldHandlerId = entityDbValue.getCompensationActivityInstanceId();
      if (record.getState() != CompensationSubscriptionLifeCycle.TRIGGERED
          || record.getCompensationActivityInstanceId() != oldHandlerId) {
        handlerActivityIdDbKey.wrapLong(oldHandlerId);
        handlerIndexColumnFamily.delete(handlerActivityIdDbKey);
      }
    }
    entityDbValue.wrap(record);
    subscriptionColumnFamily.put(subscriptionIdDbKey, entityDbValue);
    if (record.getState() == CompensationSubscriptionLifeCycle.TRIGGERED
        && record.getCompensationActivityInstanceId() > 0) {
      handlerActivityIdDbKey.wrapLong(record.getCompensationActivityInstanceId());
      handlerSubscriptionIdDbValue.wrapLong(key);
      handlerIndexColumnFamily.put(handlerActivityIdDbKey, handlerSubscriptionIdDbValue);
    }
  }

  @Override
  public void delete(final long key) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
      scopeIdDbKey.wrapLong(entityDbValue.getScopeActivityInstanceId());
      invertedSeqDbKey.wrapLong(invertSeq(entityDbValue.getCompletionSeq()));
      processInstanceIdDbKey.wrapLong(entityDbValue.getProcessInstanceId());
      final long oldHandlerId = entityDbValue.getCompensationActivityInstanceId();
      final boolean wasTriggered =
          entityDbValue.getState() == CompensationSubscriptionLifeCycle.TRIGGERED;
      subscriptionColumnFamily.delete(subscriptionIdDbKey);
      scopeIndexColumnFamily.delete(scopeIndexKey);
      processInstanceIndexColumnFamily.delete(processInstanceIndexKey);
      if (wasTriggered && oldHandlerId > 0) {
        handlerActivityIdDbKey.wrapLong(oldHandlerId);
        handlerIndexColumnFamily.delete(handlerActivityIdDbKey);
      }
    }
  }

  @Override
  public Optional<CompensationSubscriptionRecord> query(final long key) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    return Optional.ofNullable(subscriptionColumnFamily.get(subscriptionIdDbKey))
        .map(v -> v.unwrap(recordBuffer));
  }

  @Override
  public Optional<CompensationSubscriptionRecord> findNextCreatedInScope(
      final long scopeActivityInstanceId,
      final String activityRefFilter,
      final long maxCompletionSeqExclusive) {
    if (maxCompletionSeqExclusive <= 0) {
      return Optional.empty();
    }
    final boolean filterByRef = activityRefFilter != null && !activityRefFilter.isBlank();
    final List<CompensationSubscriptionRecord> found = new ArrayList<>(1);
    scopeIdDbKey.wrapLong(scopeActivityInstanceId);
    final boolean useCursor =
        maxCompletionSeqExclusive > 0 && maxCompletionSeqExclusive < Long.MAX_VALUE;
    if (useCursor) {
      invertedSeqDbKey.wrapLong(invertSeq(maxCompletionSeqExclusive - 1));
      subscriptionIdDbKey.wrapLong(0L);
      scopeIndexColumnFamily.whileEqualPrefix(
          scopeIdDbKey,
          scopeIndexKey,
          (_, _) -> {
            return visitIfMatchingCreated(
                filterByRef, activityRefFilter, maxCompletionSeqExclusive, found);
          });
    } else {
      scopeIndexColumnFamily.whileEqualPrefix(
          scopeIdDbKey,
          (_, _) -> {
            return visitIfMatchingCreated(
                filterByRef, activityRefFilter, maxCompletionSeqExclusive, found);
          });
    }
    return found.isEmpty() ? Optional.empty() : Optional.of(found.getFirst());
  }

  private boolean visitIfMatchingCreated(
      final boolean filterByRef,
      final String activityRefFilter,
      final long maxCompletionSeqExclusive,
      final List<CompensationSubscriptionRecord> found) {
    entityDbValue.reset();
    if (subscriptionColumnFamily.get(subscriptionIdDbKey) == null) {
      return true;
    }
    final CompensationSubscriptionRecord candidate = entityDbValue.unwrap(recordBuffer);
    if (candidate.getCompletionSeq() >= maxCompletionSeqExclusive) {
      return true;
    }
    if (candidate.getState() != CompensationSubscriptionLifeCycle.CREATED) {
      return true;
    }
    if (filterByRef && !activityRefFilter.equals(candidate.getCompensableActivityDefinitionKey())) {
      return true;
    }
    final CompensationSubscriptionRecord copy = new CompensationSubscriptionRecord();
    copy.cloneFrom(candidate);
    found.add(copy);
    return false;
  }

  @Override
  public boolean hasInFlightInScope(final long scopeActivityInstanceId) {
    final boolean[] found = {false};
    scopeIdDbKey.wrapLong(scopeActivityInstanceId);
    scopeIndexColumnFamily.whileEqualPrefix(
        scopeIdDbKey,
        (_, _) -> {
          entityDbValue.reset();
          if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null
              && entityDbValue.getState() == CompensationSubscriptionLifeCycle.TRIGGERED) {
            found[0] = true;
            return false;
          }
          return true;
        });
    return found[0];
  }

  @Override
  public Optional<CompensationSubscriptionRecord> findTriggeredByHandlerActivity(
      final long compensationActivityInstanceId) {
    if (compensationActivityInstanceId <= 0) {
      return Optional.empty();
    }
    handlerActivityIdDbKey.wrapLong(compensationActivityInstanceId);
    final LongType subIdVal = handlerIndexColumnFamily.get(handlerActivityIdDbKey);
    if (subIdVal == null) {
      return Optional.empty();
    }
    subscriptionIdDbKey.wrapLong(subIdVal.getValue());
    entityDbValue.reset();
    if (subscriptionColumnFamily.get(subscriptionIdDbKey) == null) {
      return Optional.empty();
    }
    final CompensationSubscriptionRecord candidate = entityDbValue.unwrap(recordBuffer);
    if (candidate.getState() != CompensationSubscriptionLifeCycle.TRIGGERED) {
      return Optional.empty();
    }
    final CompensationSubscriptionRecord copy = new CompensationSubscriptionRecord();
    copy.cloneFrom(candidate);
    return Optional.of(copy);
  }

  @Override
  public boolean hasAnyForProcessInstance(final long processInstanceId) {
    final boolean[] found = {false};
    processInstanceIdDbKey.wrapLong(processInstanceId);
    processInstanceIndexColumnFamily.whileEqualPrefix(
        processInstanceIdDbKey,
        (_, _) -> {
          found[0] = true;
          return false;
        });
    return found[0];
  }

  @Override
  public List<CompensationSubscriptionRecord> listForProcessInstance(
      final long processInstanceId, final int limit) {
    final List<CompensationSubscriptionRecord> rows = new ArrayList<>(Math.max(1, limit));
    processInstanceIdDbKey.wrapLong(processInstanceId);
    processInstanceIndexColumnFamily.whileEqualPrefix(
        processInstanceIdDbKey,
        (_, _) -> {
          if (rows.size() >= limit) {
            return false;
          }
          entityDbValue.reset();
          if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
            final CompensationSubscriptionRecord copy = new CompensationSubscriptionRecord();
            copy.cloneFrom(entityDbValue.unwrap(recordBuffer));
            rows.add(copy);
          }
          return true;
        });
    return rows;
  }

  @Override
  public void whileRecordReverse(
      final long startAfterId,
      final BiFunction<Long, CompensationSubscriptionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      subscriptionIdDbKey.wrapLong(startAfterId);
      subscriptionColumnFamily.whileTrueReverse(
          subscriptionIdDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      subscriptionColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    subscriptionColumnFamily.forEach(
        (_, _) -> {
          if (check(subscriptionIdDbKey.getValue(), shardId)) {
            visitor.visit(
                writeKey(
                    subscriptionIdDbKey,
                    BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION),
                writeValue(entityDbValue));
            scopeIdDbKey.wrapLong(entityDbValue.getScopeActivityInstanceId());
            invertedSeqDbKey.wrapLong(invertSeq(entityDbValue.getCompletionSeq()));
            processInstanceIdDbKey.wrapLong(entityDbValue.getProcessInstanceId());
            visitor.visit(
                writeKey(
                    scopeIndexKey,
                    BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION_SCOPE_INDEX),
                writeValue(NilType.INSTANCE));
            visitor.visit(
                writeKey(
                    processInstanceIndexKey,
                    BusinessRepositoryColumnFamilies
                        .COMPENSATION_SUBSCRIPTION_PROCESS_INSTANCE_INDEX),
                writeValue(NilType.INSTANCE));
            if (entityDbValue.getState() == CompensationSubscriptionLifeCycle.TRIGGERED
                && entityDbValue.getCompensationActivityInstanceId() > 0) {
              handlerActivityIdDbKey.wrapLong(entityDbValue.getCompensationActivityInstanceId());
              handlerSubscriptionIdDbValue.wrapLong(subscriptionIdDbKey.getValue());
              visitor.visit(
                  writeKey(
                      handlerActivityIdDbKey,
                      BusinessRepositoryColumnFamilies.COMPENSATION_SUBSCRIPTION_HANDLER_INDEX),
                  writeValue(handlerSubscriptionIdDbValue));
            }
          }
        });
  }
}
