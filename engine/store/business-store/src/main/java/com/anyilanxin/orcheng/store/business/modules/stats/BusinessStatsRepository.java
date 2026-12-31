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
package com.anyilanxin.orcheng.store.business.modules.stats;

import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.IntType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 按分片前缀存储的本地业务统计仓储实现（全量本地列族，不使用 {@code GLOBAL_COLUMN_FAMILY}）： 键布局统一为 {@code (shardId, domainCode,
 * subCode)}，前缀即 4 字节大端 {@code shardId}：
 *
 * <ul>
 *   <li>分片业务域（{@link BusinessStatsDomain#isShardScoped()} 为 {@code true}）：落 {@link
 *       BusinessRepositoryColumnFamilies#BUSINESS_SHARD_STATS}（{@code LOCAL_COLUMN_FAMILY}），实现
 *       {@link RockShardDataSplit}，随分片拆分、合并、摘除原生迁移，无任何重算逻辑；
 *   <li>部署副本本地域（定义/模版/开始消息·信号订阅）：落 {@link
 *       BusinessRepositoryColumnFamilies#BUSINESS_LOCAL_STATS}（{@code DEFAULT_COLUMN_FAMILY}），
 *       仅反映本分区本地状态，不在缩容全库合并时被迁出方覆盖。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class BusinessStatsRepository
    implements MutableBusinessStatsRepository, RockShardDataSplit {

  private final IntType shardIdKey;
  private final IntType domainCodeKey;
  private final CompositeKeyType<IntType, IntType> shardDomainPrefixKey;
  private final IntType subCodeKey;
  private final CompositeKeyType<CompositeKeyType<IntType, IntType>, IntType> compositeKey;
  private final LongType countValue;
  private final ColumnFamily<CompositeKeyType<CompositeKeyType<IntType, IntType>, IntType>, LongType>
      shardStatsColumnFamily;
  private final ColumnFamily<CompositeKeyType<CompositeKeyType<IntType, IntType>, IntType>, LongType>
      localStatsColumnFamily;

  public BusinessStatsRepository(final KvStore db, final TransactionContext transaction) {
    this(db, transaction, null);
  }

  public BusinessStatsRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    if (splitRegister != null) {
      splitRegister.register(this);
    }
    shardIdKey = new IntType();
    domainCodeKey = new IntType();
    shardDomainPrefixKey = new CompositeKeyType<>(shardIdKey, domainCodeKey);
    subCodeKey = new IntType();
    compositeKey = new CompositeKeyType<>(shardDomainPrefixKey, subCodeKey);
    countValue = new LongType();
    shardStatsColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.BUSINESS_SHARD_STATS,
            transaction,
            compositeKey,
            countValue);
    localStatsColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.BUSINESS_LOCAL_STATS,
            transaction,
            compositeKey,
            countValue);
  }

  private ColumnFamily<CompositeKeyType<CompositeKeyType<IntType, IntType>, IntType>, LongType>
      columnFamilyFor(final BusinessStatsDomain domain) {
    return domain.isShardScoped() ? shardStatsColumnFamily : localStatsColumnFamily;
  }

  @Override
  public long getCount(
      final int shardId, final BusinessStatsDomain domain, final int subCode) {
    shardIdKey.wrapInt(shardId);
    domainCodeKey.wrapInt(domain.code());
    subCodeKey.wrapInt(subCode);
    final LongType stored = columnFamilyFor(domain).get(compositeKey);
    return stored == null ? 0L : stored.getValue();
  }

  @Override
  public long getSumCount(
      final int[] shardIds, final BusinessStatsDomain domain, final int subCode) {
    long total = 0L;
    for (final int shardId : shardIds) {
      total += getCount(shardId, domain, subCode);
    }
    return total;
  }

  @Override
  public Map<Integer, Long> getDomainCounts(final int shardId, final BusinessStatsDomain domain) {
    final Map<Integer, Long> counts = new LinkedHashMap<>();
    shardIdKey.wrapInt(shardId);
    domainCodeKey.wrapInt(domain.code());
    columnFamilyFor(domain)
        .whileEqualPrefix(
            shardDomainPrefixKey,
            (key, value) -> {
              final long count = value.getValue();
              if (count > 0L) {
                counts.put(key.getSecond().getValue(), count);
              }
              return true;
            });
    return counts;
  }

  @Override
  public <E extends Enum<E>> Map<String, Long> getStateCounts(
      final int shardId, final BusinessStatsDomain domain, final Class<E> enumType) {
    final Map<Integer, Long> raw = getDomainCounts(shardId, domain);
    return projectStateCounts(raw, enumType);
  }

  @Override
  public <E extends Enum<E>> Map<String, Long> getSumStateCounts(
      final int[] shardIds, final BusinessStatsDomain domain, final Class<E> enumType) {
    final Map<Integer, Long> merged = new LinkedHashMap<>();
    for (final int shardId : shardIds) {
      shardIdKey.wrapInt(shardId);
      domainCodeKey.wrapInt(domain.code());
      columnFamilyFor(domain)
          .whileEqualPrefix(
              shardDomainPrefixKey,
              (key, value) -> {
                final long count = value.getValue();
                if (count > 0L) {
                  merged.merge(key.getSecond().getValue(), count, Long::sum);
                }
                return true;
              });
    }
    return projectStateCounts(merged, enumType);
  }

  private static <E extends Enum<E>> Map<String, Long> projectStateCounts(
      final Map<Integer, Long> raw, final Class<E> enumType) {
    final E[] constants = enumType.getEnumConstants();
    final Map<String, Long> result = new LinkedHashMap<>();
    for (final E constant : constants) {
      final Long count = raw.get(SUB_STATE_BASE + constant.ordinal());
      if (count != null && count > 0L) {
        result.put(constant.name(), count);
      }
    }
    return result;
  }

  @Override
  public void addDelta(
      final int shardId, final BusinessStatsDomain domain, final int subCode, final long delta) {
    if (delta == 0L) {
      return;
    }
    final var cf = columnFamilyFor(domain);
    shardIdKey.wrapInt(shardId);
    domainCodeKey.wrapInt(domain.code());
    subCodeKey.wrapInt(subCode);
    final LongType stored = cf.get(compositeKey);
    final long next = (stored == null ? 0L : stored.getValue()) + delta;
    if (next <= 0L) {
      if (stored != null) {
        cf.delete(compositeKey);
      }
    } else {
      countValue.wrapLong(next);
      cf.put(compositeKey, countValue);
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    // 键首段即 4 字节大端 shardId，直接按前缀 O(分片计数项) 精准导出/摘除，不扫描其他分片
    shardIdKey.wrapInt(shardId);
    shardStatsColumnFamily.whileEqualPrefix(
        shardIdKey,
        (key, value) -> {
          visitor.visit(
              writeKey(key, BusinessRepositoryColumnFamilies.BUSINESS_SHARD_STATS),
              writeValue(value));
          return true;
        });
  }
}
