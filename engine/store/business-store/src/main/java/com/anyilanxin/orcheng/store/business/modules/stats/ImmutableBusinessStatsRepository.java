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

import java.util.Map;

/**
 * 按分片前缀存储的 O(1) 本地业务统计只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface ImmutableBusinessStatsRepository {

  /** 域内总数子码 */
  int SUB_TOTAL = 0;

  /** 域内附加计数子码（如流程定义不重复最新键数） */
  int SUB_EXTRA_1 = 1;

  /** 域内状态/类型细分计数起始偏移（实际子码 = SUB_STATE_BASE + enum.ordinal()） */
  int SUB_STATE_BASE = 100;

  /** O(1) 读取指定分片、域与子码的当前计数值，缺失返回 0 */
  long getCount(int shardId, BusinessStatsDomain domain, int subCode);

  /** O(shards) 汇总多个分片（本分区分片 + 代理分片）下指定域与子码的计数总和 */
  long getSumCount(int[] shardIds, BusinessStatsDomain domain, int subCode);

  /** 读取指定分片与域下全部非零计数值（subCode -> count） */
  Map<Integer, Long> getDomainCounts(int shardId, BusinessStatsDomain domain);

  /** 按枚举类型投影指定分片与域的状态/类型细分计数值（enum.name() -> count，仅含 > 0 项） */
  <E extends Enum<E>> Map<String, Long> getStateCounts(
      int shardId, BusinessStatsDomain domain, Class<E> enumType);

  /** 按枚举类型汇总多个分片（本分区分片 + 代理分片）下指定域的状态/类型细分计数值 */
  <E extends Enum<E>> Map<String, Long> getSumStateCounts(
      int[] shardIds, BusinessStatsDomain domain, Class<E> enumType);
}
