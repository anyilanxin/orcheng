/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.function.LongPredicate;

/**
 * 定时器域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableTimerEventRepository extends ShardDataSplit {
  TimerEventRecord query(long key);

  Long processTimersWithDueDateBefore(long timestamp, TimerVisitor timerVisitor);

  /** 到期扫描快路径：在主表点查与反序列化前先用 {@code shouldStopBeforeRead} 判定是否停头（如队首已在途或预算耗尽）。 */
  default Long processTimersWithDueDateBefore(
      final long timestamp,
      final LongPredicate shouldStopBeforeRead,
      final TimerVisitor timerVisitor) {
    return processTimersWithDueDateBefore(timestamp, timerVisitor);
  }

  /**
   * 到期扫描快路径（带起始到期时间下界游标）：{@code startDueDate >= 0} 时直接从 {@code (startDueDate, 0)} seek， 跳过已删除的头部
   * tombstone；{@code startDueDate < 0} 时从列族最头部全量起扫。
   */
  default Long processTimersWithDueDateBefore(
      final long timestamp,
      final long startDueDate,
      final LongPredicate shouldStopBeforeRead,
      final TimerVisitor timerVisitor) {
    return processTimersWithDueDateBefore(timestamp, shouldStopBeforeRead, timerVisitor);
  }

  void visitorStartTimerByTenantAndProcessDefinitionKey(
      String tenantId, String processDefinitionKey, TimerVisitor visitor);

  void visitorActivityTimerByActivityInstanceId(long activityInstanceId, TimerVisitor visitor);

  @FunctionalInterface
  interface TimerVisitor {
    boolean visit(TimerEventRecord record);
  }
}
