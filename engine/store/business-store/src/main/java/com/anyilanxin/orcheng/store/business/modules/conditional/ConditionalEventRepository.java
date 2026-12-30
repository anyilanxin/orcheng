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
package com.anyilanxin.orcheng.store.business.modules.conditional;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.core.types.NilType;
import com.anyilanxin.orcheng.store.business.core.types.StringType;
import com.anyilanxin.orcheng.store.business.core.types.TenantAwareKeyType;
import com.anyilanxin.orcheng.store.business.modules.conditional.record.ConditionalSubscriptionEntity;
import java.util.Optional;
import java.util.function.BiFunction;

/** 条件事件订阅 RocksDB 仓储实现（本地订阅主表 + 双索引，以及全局条件开始事件订阅主表 + 租户/定义双索引）。 */
public class ConditionalEventRepository
    implements MutableConditionalEventRepository, RockShardDataSplit {
  private final LongType subscriptionIdDbKey;
  private final LongType processInstanceIdDbKey;
  private final LongType activityInstanceIdDbKey;
  private final StringType tenantIdDbKey;
  private final StringType processDefinitionKeyDbKey;
  private final ConditionalSubscriptionEntity entityDbValue;
  private final ConditionalSubscriptionRecord recordBuffer;
  private final CompositeKeyType<LongType, LongType> processInstanceIndexKey;
  private final CompositeKeyType<LongType, LongType> activityInstanceIndexKey;

  private final TenantAwareKeyType<LongType> startTenantIndexKey;
  private final CompositeKeyType<StringType, LongType> startProcessDefSubscriptionCompositeKey;
  private final TenantAwareKeyType<CompositeKeyType<StringType, LongType>> startProcessDefIndexKey;
  private final TenantAwareKeyType<StringType> startProcessDefPrefixQueryKey;

  private final ColumnFamily<LongType, ConditionalSubscriptionEntity> subscriptionColumnFamily;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      processInstanceIndexColumnFamily;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      activityInstanceIndexColumnFamily;

  private final ColumnFamily<LongType, ConditionalSubscriptionEntity>
      startEventSubscriptionColumnFamily;
  private final ColumnFamily<TenantAwareKeyType<LongType>, NilType> startTenantIndexColumnFamily;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, LongType>>, NilType>
      startProcessDefIndexColumnFamily;

  public ConditionalEventRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    splitRegister.register(this);
    subscriptionIdDbKey = new LongType();
    processInstanceIdDbKey = new LongType();
    activityInstanceIdDbKey = new LongType();
    tenantIdDbKey = new StringType();
    processDefinitionKeyDbKey = new StringType();
    entityDbValue = new ConditionalSubscriptionEntity();
    recordBuffer = new ConditionalSubscriptionRecord();
    processInstanceIndexKey = new CompositeKeyType<>(processInstanceIdDbKey, subscriptionIdDbKey);
    activityInstanceIndexKey = new CompositeKeyType<>(activityInstanceIdDbKey, subscriptionIdDbKey);

    startTenantIndexKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, subscriptionIdDbKey, TenantAwareKeyType.PlacementType.PREFIX);
    startProcessDefSubscriptionCompositeKey =
        new CompositeKeyType<>(processDefinitionKeyDbKey, subscriptionIdDbKey);
    startProcessDefIndexKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            startProcessDefSubscriptionCompositeKey,
            TenantAwareKeyType.PlacementType.PREFIX);
    startProcessDefPrefixQueryKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, processDefinitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);

    subscriptionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.CONDITIONAL_SUBSCRIPTION,
            transaction,
            subscriptionIdDbKey,
            entityDbValue);
    processInstanceIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.CONDITIONAL_SUBSCRIPTION_PROCESS_INSTANCE_INDEX,
            transaction,
            processInstanceIndexKey,
            NilType.INSTANCE);
    activityInstanceIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.CONDITIONAL_SUBSCRIPTION_ACTIVITY_INSTANCE_INDEX,
            transaction,
            activityInstanceIndexKey,
            NilType.INSTANCE);

    startEventSubscriptionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.START_EVENT_CONDITIONAL_SUBSCRIPTION,
            transaction,
            subscriptionIdDbKey,
            entityDbValue);
    startTenantIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.START_EVENT_CONDITIONAL_SUBSCRIPTION_TENANT_INDEX,
            transaction,
            startTenantIndexKey,
            NilType.INSTANCE);
    startProcessDefIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies
                .START_EVENT_CONDITIONAL_SUBSCRIPTION_PROCESS_DEFINITION_KEY_INDEX,
            transaction,
            startProcessDefIndexKey,
            NilType.INSTANCE);
  }

  @Override
  public void save(final long key, final ConditionalSubscriptionRecord record) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    if (record.getSubscriptionType() == ConditionalSubscriptionType.PROCESS_START_EVENT) {
      startEventSubscriptionColumnFamily.put(subscriptionIdDbKey, entityDbValue);
      tenantIdDbKey.wrapString(record.getTenantId());
      processDefinitionKeyDbKey.wrapString(record.getProcessDefinitionKey());
      startTenantIndexColumnFamily.put(startTenantIndexKey, NilType.INSTANCE);
      startProcessDefIndexColumnFamily.put(startProcessDefIndexKey, NilType.INSTANCE);
    } else {
      subscriptionColumnFamily.put(subscriptionIdDbKey, entityDbValue);
      processInstanceIdDbKey.wrapLong(record.getProcessInstanceId());
      processInstanceIndexColumnFamily.put(processInstanceIndexKey, NilType.INSTANCE);
      activityInstanceIdDbKey.wrapLong(record.getActivityInstanceId());
      activityInstanceIndexColumnFamily.put(activityInstanceIndexKey, NilType.INSTANCE);
    }
  }

  @Override
  public void update(final long key, final ConditionalSubscriptionRecord record) {
    delete(key);
    save(key, record);
  }

  @Override
  public void delete(final long key) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (Protocol.decodeShardId(key) == BUSINESS_RAFT_GLOBAL_SHARD) {
      if (startEventSubscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
        tenantIdDbKey.wrapString(entityDbValue.getTenantId());
        processDefinitionKeyDbKey.wrapString(entityDbValue.getProcessDefinitionKey());
        startEventSubscriptionColumnFamily.delete(subscriptionIdDbKey);
        startTenantIndexColumnFamily.delete(startTenantIndexKey);
        startProcessDefIndexColumnFamily.delete(startProcessDefIndexKey);
      }
    } else {
      if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
        processInstanceIdDbKey.wrapLong(entityDbValue.getProcessInstanceId());
        activityInstanceIdDbKey.wrapLong(entityDbValue.getActivityInstanceId());
        subscriptionColumnFamily.delete(subscriptionIdDbKey);
        processInstanceIndexColumnFamily.delete(processInstanceIndexKey);
        activityInstanceIndexColumnFamily.delete(activityInstanceIndexKey);
      }
    }
  }

  @Override
  public Optional<ConditionalSubscriptionRecord> query(final long key) {
    subscriptionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (Protocol.decodeShardId(key) == BUSINESS_RAFT_GLOBAL_SHARD) {
      return Optional.ofNullable(startEventSubscriptionColumnFamily.get(subscriptionIdDbKey))
          .map(v -> v.unwrap(recordBuffer));
    }
    return Optional.ofNullable(subscriptionColumnFamily.get(subscriptionIdDbKey))
        .map(v -> v.unwrap(recordBuffer));
  }

  @Override
  public boolean hasProcessInstanceSubscriptions(final long processInstanceId) {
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
  public void visitorByProcessInstanceId(
      final long processInstanceId, final ConditionalVisitor visitor) {
    processInstanceIdDbKey.wrapLong(processInstanceId);
    processInstanceIndexColumnFamily.whileEqualPrefix(
        processInstanceIdDbKey,
        (_, _) -> {
          entityDbValue.reset();
          if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
            return visitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          return true;
        });
  }

  @Override
  public void visitorByActivityInstanceId(
      final long activityInstanceId, final ConditionalVisitor visitor) {
    activityInstanceIdDbKey.wrapLong(activityInstanceId);
    activityInstanceIndexColumnFamily.whileEqualPrefix(
        activityInstanceIdDbKey,
        (_, _) -> {
          entityDbValue.reset();
          if (subscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
            return visitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          return true;
        });
  }

  @Override
  public void visitorStartConditionalByTenantAndProcessDefinitionKey(
      final String tenantId, final String processDefinitionKey, final ConditionalVisitor visitor) {
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processDefinitionKey);
    startProcessDefIndexColumnFamily.whileEqualPrefix(
        startProcessDefPrefixQueryKey,
        (_, _) -> {
          entityDbValue.reset();
          if (startEventSubscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
            return visitor.visit(entityDbValue.unwrap(recordBuffer));
          }
          return true;
        });
  }

  @Override
  public void visitorStartConditionalAfter(
      final String tenantId,
      final String processDefinitionKey,
      final long afterSubscriptionId,
      final ConditionalVisitor visitor) {
    if (afterSubscriptionId == Long.MAX_VALUE) {
      return;
    }
    tenantIdDbKey.wrapString(tenantId);
    final boolean filterByDefKey = processDefinitionKey != null && !processDefinitionKey.isBlank();
    if (filterByDefKey) {
      processDefinitionKeyDbKey.wrapString(processDefinitionKey);
      if (afterSubscriptionId <= 0) {
        startProcessDefIndexColumnFamily.whileEqualPrefix(
            startProcessDefPrefixQueryKey,
            (_, _) -> {
              return visitStartRow(visitor);
            });
      } else {
        subscriptionIdDbKey.wrapLong(afterSubscriptionId + 1);
        startProcessDefIndexColumnFamily.whileEqualPrefix(
            startProcessDefPrefixQueryKey,
            startProcessDefIndexKey,
            (_, _) -> {
              if (subscriptionIdDbKey.getValue() <= afterSubscriptionId) {
                return true;
              }
              return visitStartRow(visitor);
            });
      }
      return;
    }
    if (afterSubscriptionId <= 0) {
      startTenantIndexColumnFamily.whileEqualPrefix(
          tenantIdDbKey,
          (_, _) -> {
            return visitStartRow(visitor);
          });
    } else {
      subscriptionIdDbKey.wrapLong(afterSubscriptionId + 1);
      startTenantIndexColumnFamily.whileEqualPrefix(
          tenantIdDbKey,
          startTenantIndexKey,
          (_, _) -> {
            if (subscriptionIdDbKey.getValue() <= afterSubscriptionId) {
              return true;
            }
            return visitStartRow(visitor);
          });
    }
  }

  private boolean visitStartRow(final ConditionalVisitor visitor) {
    entityDbValue.reset();
    if (startEventSubscriptionColumnFamily.get(subscriptionIdDbKey) != null) {
      return visitor.visit(entityDbValue.unwrap(recordBuffer));
    }
    return true;
  }

  @Override
  public void whileStartRecordReverse(
      final long startAfterId,
      final BiFunction<Long, ConditionalSubscriptionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      subscriptionIdDbKey.wrapLong(startAfterId);
      startEventSubscriptionColumnFamily.whileTrueReverse(
          subscriptionIdDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      startEventSubscriptionColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public void whileActivityRecordReverse(
      final long startAfterId,
      final BiFunction<Long, ConditionalSubscriptionRecord, Boolean> callback) {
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
                    subscriptionIdDbKey, BusinessRepositoryColumnFamilies.CONDITIONAL_SUBSCRIPTION),
                writeValue(entityDbValue));
            processInstanceIdDbKey.wrapLong(entityDbValue.getProcessInstanceId());
            activityInstanceIdDbKey.wrapLong(entityDbValue.getActivityInstanceId());
            visitor.visit(
                writeKey(
                    processInstanceIndexKey,
                    BusinessRepositoryColumnFamilies
                        .CONDITIONAL_SUBSCRIPTION_PROCESS_INSTANCE_INDEX),
                writeValue(NilType.INSTANCE));
            visitor.visit(
                writeKey(
                    activityInstanceIndexKey,
                    BusinessRepositoryColumnFamilies
                        .CONDITIONAL_SUBSCRIPTION_ACTIVITY_INSTANCE_INDEX),
                writeValue(NilType.INSTANCE));
          }
        });
  }
}
