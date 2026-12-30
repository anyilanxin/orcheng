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
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

/** 补偿订阅只读仓储契约（LIFO O(1) 定位与有界游标分页清理）。 */
public interface ImmutableCompensationEventRepository {

  Optional<CompensationSubscriptionRecord> query(long compensationSubscriptionId);

  /**
   * 按作用域 LIFO 逆序定位下一条匹配 {@code CREATED} 订阅（利用 {@code SCOPE_INDEX} 复合键，O(1) 内存）。
   *
   * @param scopeActivityInstanceId 作用域活动实例 id（子流程/事务/流程实例 id）
   * @param activityRefFilter 可选 {@code activityRef} 过滤；null 或空串表示匹配作用域内全部
   * @param maxCompletionSeqExclusive 游标上限（{@code Long.MAX_VALUE} 表示从最新栈顶开始）
   */
  Optional<CompensationSubscriptionRecord> findNextCreatedInScope(
      long scopeActivityInstanceId, String activityRefFilter, long maxCompletionSeqExclusive);

  /** 检查指定作用域内是否仍有在途（{@code TRIGGERED}）的补偿处理器未完成。 */
  boolean hasInFlightInScope(long scopeActivityInstanceId);

  /** O(1) 按补偿处理器活动实例 id（或 {@code DEFAULT_SUB_PROCESS} 内层作用域 id）查找关联的 {@code TRIGGERED} 订阅。 */
  Optional<CompensationSubscriptionRecord> findTriggeredByHandlerActivity(
      long compensationActivityInstanceId);

  /** 检查流程实例下是否仍存在未清理的补偿订阅。 */
  boolean hasAnyForProcessInstance(long processInstanceId);

  /** 有界读取流程实例下最多 {@code limit} 条未清理补偿订阅（供根流程终态分批清理）。 */
  List<CompensationSubscriptionRecord> listForProcessInstance(long processInstanceId, int limit);

  /** 按订阅 ID 降序游标扫描（供 {@code engine/query} 分页只读查询）。 */
  void whileRecordReverse(
      long startAfterId, BiFunction<Long, CompensationSubscriptionRecord, Boolean> callback);
}
