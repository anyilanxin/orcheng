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

import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.Optional;
import java.util.function.BiFunction;

/** 条件事件订阅只读仓储接口。 */
public interface ImmutableConditionalEventRepository extends ShardDataSplit {
  Optional<ConditionalSubscriptionRecord> query(long key);

  boolean hasProcessInstanceSubscriptions(long processInstanceId);

  void visitorByProcessInstanceId(long processInstanceId, ConditionalVisitor visitor);

  void visitorByActivityInstanceId(long activityInstanceId, ConditionalVisitor visitor);

  void visitorStartConditionalByTenantAndProcessDefinitionKey(
      String tenantId, String processDefinitionKey, ConditionalVisitor visitor);

  /**
   * 按游标升序分批扫描全局条件开始事件订阅（{@code processDefinitionKey} 非空时走租户+定义 key 索引，否则走租户索引）。
   *
   * @param afterSubscriptionId 排他游标（{@code <= 0} 从头扫描）
   */
  void visitorStartConditionalAfter(
      String tenantId,
      String processDefinitionKey,
      long afterSubscriptionId,
      ConditionalVisitor visitor);

  void whileStartRecordReverse(
      long startAfterId, BiFunction<Long, ConditionalSubscriptionRecord, Boolean> callback);

  void whileActivityRecordReverse(
      long startAfterId, BiFunction<Long, ConditionalSubscriptionRecord, Boolean> callback);

  @FunctionalInterface
  interface ConditionalVisitor {
    boolean visit(ConditionalSubscriptionRecord record);
  }
}
