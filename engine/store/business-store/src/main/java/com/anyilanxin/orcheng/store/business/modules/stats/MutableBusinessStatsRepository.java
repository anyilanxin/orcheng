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

/**
 * 按分片前缀存储的 O(1) 本地业务统计可写仓储接口：在业务实体的同一 RocksDB 事务中按实体归属 {@code shardId} 原子增减计数。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface MutableBusinessStatsRepository extends ImmutableBusinessStatsRepository {

  /** 原子增减指定分片与计数项（结果 <= 0 时删除键，防止负数与零值堆积） */
  void addDelta(int shardId, BusinessStatsDomain domain, int subCode, long delta);

  /** 实体新增：指定分片下总数 +1，且指定状态/类型（非空时）+1 */
  default void onInsert(
      final int shardId, final BusinessStatsDomain domain, final Enum<?> stateOrType) {
    addDelta(shardId, domain, SUB_TOTAL, 1L);
    if (stateOrType != null) {
      addDelta(shardId, domain, SUB_STATE_BASE + stateOrType.ordinal(), 1L);
    }
  }

  /** 实体删除：指定分片下总数 -1，且指定状态/类型（非空时）-1 */
  default void onDelete(
      final int shardId, final BusinessStatsDomain domain, final Enum<?> stateOrType) {
    addDelta(shardId, domain, SUB_TOTAL, -1L);
    if (stateOrType != null) {
      addDelta(shardId, domain, SUB_STATE_BASE + stateOrType.ordinal(), -1L);
    }
  }

  /** 实体状态/类型变更：仅当新旧枚举不同时做旧 -1、新 +1 */
  default void onStateChange(
      final int shardId,
      final BusinessStatsDomain domain,
      final Enum<?> oldState,
      final Enum<?> newState) {
    if (oldState == newState) {
      return;
    }
    if (oldState != null) {
      addDelta(shardId, domain, SUB_STATE_BASE + oldState.ordinal(), -1L);
    }
    if (newState != null) {
      addDelta(shardId, domain, SUB_STATE_BASE + newState.ordinal(), 1L);
    }
  }
}
