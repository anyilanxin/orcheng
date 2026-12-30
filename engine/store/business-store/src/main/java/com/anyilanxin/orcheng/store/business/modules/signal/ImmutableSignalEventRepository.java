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
package com.anyilanxin.orcheng.store.business.modules.signal;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

/**
 * 信号域只读仓储接口：订阅与分发关联的查询。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableSignalEventRepository extends ShardDataSplit {
  Optional<SignalSubscriptionRecord> query(long key);

  Optional<SignalDistributeCorrelateRecord> queryCorrelate(long key);

  List<SignalSubscriptionRecord> queryCorrelateDetail(long key);

  void visitorSignal(String signalName, String tenantId, SignalVisitor visitor);

  /**
   * 按 {@code (tenantId, signalName, signalSubscriptionId)} 升序从 {@code afterSubscriptionId}
   * 之后游标遍历活动信号订阅（严格排他；{@code afterSubscriptionId <= 0} 时从头遍历）。回调返回 {@code false} 提前终止。
   */
  void visitorSignalAfter(
      String signalName, String tenantId, long afterSubscriptionId, SignalVisitor visitor);

  void visitorStartSignal(String signalName, String tenantId, SignalVisitor visitor);

  void visitorStartSignalByTenantAndProcessDefinitionKey(
      String tenantId, String processDefinitionKey, SignalVisitor visitor);

  void visitorActivitySignalByActivityInstanceId(long activityInstanceId, SignalVisitor visitor);

  /**
   * 按订阅 ID 降序游标遍历开始事件信号订阅列族 {@code START_EVENT_SIGNAL_SUBSCRIPTION}。
   *
   * <p>{@code startAfterId > 0} 时严格从小于该 ID 的记录开始（排他游标）；回调返回 {@code false} 提前终止。 回调内传入的 record
   * 复用仓储内部缓冲，回调内须完成字段提取或自行 copy，且不得嵌套调用本仓储的其他方法。
   */
  void whileStartRecordReverse(
      long startAfterId, BiFunction<Long, SignalSubscriptionRecord, Boolean> callback);

  /**
   * 按订阅 ID 降序游标遍历活动信号订阅列族 {@code SIGNAL_SUBSCRIPTION}。
   *
   * <p>{@code startAfterId > 0} 时严格从小于该 ID 的记录开始（排他游标）；回调返回 {@code false} 提前终止。 回调内传入的 record
   * 复用仓储内部缓冲，回调内须完成字段提取或自行 copy，且不得嵌套调用本仓储的其他方法。
   */
  void whileActivityRecordReverse(
      long startAfterId, BiFunction<Long, SignalSubscriptionRecord, Boolean> callback);

  @FunctionalInterface
  interface SignalVisitor {
    boolean visit(SignalSubscriptionRecord record);
  }
}
