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
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.function.BiFunction;
import java.util.function.LongPredicate;

/**
 * 定时器域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableTimerEventRepository extends ShardDataSplit {
  TimerEventRecord query(long key);

  /** 查询开始事件定时主表 {@code START_EVENT_TIMER}（仅 {@code PROCESS_START_EVENT}）。 */
  TimerEventRecord queryStartTimer(long key);

  /** 快速判定给定 {@code timerId} 是否属于开始事件定时（供启动闸门点查）。 */
  boolean isStartTimer(long key);

  /** 遍历 {@code START_EVENT_TIMER} 全部开始事件定时（返回 false 提前终止）。 */
  void forEachStartTimer(TimerVisitor visitor);

  /** 遍历 {@code TIMER} 全部活动/边界定时（返回 false 提前终止）。 */
  void forEachActivityTimer(TimerVisitor visitor);

  /**
   * 按定时器 ID 降序游标遍历开始事件定时主表 {@code START_EVENT_TIMER}。
   *
   * <p>{@code startAfterId > 0} 时严格从小于该 ID 的记录开始（排他游标）；回调返回 {@code false} 提前终止。 回调内传入的 record
   * 复用仓储内部缓冲，回调内须完成字段提取或自行 copy，且不得嵌套调用本仓储的其他方法。
   */
  void whileStartRecordReverse(
      long startAfterId, BiFunction<Long, TimerEventRecord, Boolean> callback);

  /**
   * 按定时器 ID 降序游标遍历活动/边界定时主表 {@code TIMER}。
   *
   * <p>{@code startAfterId > 0} 时严格从小于该 ID 的记录开始（排他游标）；回调返回 {@code false} 提前终止。 回调内传入的 record
   * 复用仓储内部缓冲，回调内须完成字段提取或自行 copy，且不得嵌套调用本仓储的其他方法。
   */
  void whileActivityRecordReverse(
      long startAfterId, BiFunction<Long, TimerEventRecord, Boolean> callback);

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

  /**
   * 纯索引扫描 {@code TIMER_DUE_DATE}：仅读取 {@code (dueDate, timerId)}，不做主表点查与反序列化。 返回首个未消费条目的 {@code
   * dueDate}（含超出 {@code upperBoundDueDate} 的首条）；全部扫描完毕返回 {@code -1L}。
   */
  default long scanDueDateIndex(
      final long upperBoundDueDate, final long startDueDate, final TimerIndexVisitor visitor) {
    return processTimersWithDueDateBefore(
        upperBoundDueDate,
        startDueDate,
        _ -> false,
        record -> visitor.visit(record.getDueDate(), record.getTimerId()));
  }

  void visitorStartTimerByTenantAndProcessDefinitionKey(
      String tenantId, String processDefinitionKey, TimerVisitor visitor);

  void visitorActivityTimerByActivityInstanceId(long activityInstanceId, TimerVisitor visitor);

  @FunctionalInterface
  interface TimerVisitor {
    boolean visit(TimerEventRecord record);
  }

  @FunctionalInterface
  interface TimerIndexVisitor {
    /** 返回 true 继续扫描；返回 false 停在当前条目上（其 dueDate 作为 nextDueDate 返回）。 */
    boolean visit(long dueDate, long timerId);
  }
}
