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
package com.anyilanxin.orcheng.sink.runtime;

import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.TypedRecordReader;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.sink.metrics.SinkMetrics;
import java.time.InstantSource;
import java.util.List;

/**
 * 把一条原始日志条目转换成类型化记录，并按顺序、恰好一次地交给每个槽位。
 *
 * <p>同一时刻一条记录最多投递给一个槽位。槽位失败时分发即停，并记住在槽位列表中的位置， 重试时从失败的槽位继续，而不是重新投递给已成功的那些。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class RecordDispatcher {

  private final RecordValueMapper valueMapper = DefaultRecordValueMapper.getInstance();
  private final RecordMetadata rawMetadata = new RecordMetadata();
  private final List<SinkSlot> slots;
  private final TypedRecordReader typedRecord;
  private final SinkMetrics metrics;
  private final InstantSource clock;

  private boolean dispatchable;
  private boolean matchedAnySlot;
  private long wrappedPosition;
  private int nextSlot;

  RecordDispatcher(
      final SinkMetrics metrics,
      final List<SinkSlot> slots,
      final int partitionId,
      final InstantSource clock) {
    this.metrics = metrics;
    this.slots = slots;
    this.clock = clock;
    typedRecord = new TypedRecordReader(partitionId);
  }

  /**
   * 准备一条条目的分发：先按元数据判断是否至少有一个槽位订阅，未命中任何槽位时免解码整条记录载荷。
   *
   * <p>密钥值域硬闸：{@code SECRET}/{@code SECRET_API} 记录一律不投递任何 sink——引擎侧保证 （密钥值不外流），不依赖各 sink 的 {@code
   * RecordMatcher} 自觉；被闸记录计 skipped 指标可观测。
   *
   * @param entry 原始日志条目
   */
  void wrap(final LoggedEntry entry) {
    entry.readMetadata(rawMetadata);
    wrappedPosition = entry.getPosition();

    final ValueLifeCycle lifeCycle = rawMetadata.getLifeCycle();
    final ValueType valueType = lifeCycle == null ? null : lifeCycle.getValueType();
    if (valueType == ValueType.SECRET || valueType == ValueType.SECRET_API) {
      metrics.recordSkipped(valueType);
      dispatchable = false;
      matchedAnySlot = false;
      return;
    }

    boolean anyNeedsDelivery = false;
    for (int i = 0, size = slots.size(); i < size; i++) {
      if (slots.get(i).needsDelivery(wrappedPosition, rawMetadata)) {
        anyNeedsDelivery = true;
        break;
      }
    }
    if (!anyNeedsDelivery) {
      // 无任何槽位需要投递此记录：完全跳过 payload 解码，仅在 dispatch() 中推进各槽位 skipUpTo
      dispatchable = true;
      matchedAnySlot = false;
      nextSlot = 0;
      return;
    }

    final UnifiedRecordValue value = valueMapper.getCacheValueForRead(lifeCycle);
    dispatchable = value != null;
    matchedAnySlot = dispatchable;
    if (dispatchable) {
      entry.readValue(value);
      typedRecord.wrap(entry, rawMetadata, value);
      nextSlot = 0;
    }
  }

  /**
   * 把已包装的记录分发给所有槽位，从上次失败的那个开始。
   *
   * <p>成功投递（含无缓存值记录与全槽位跳过记录的早退）返回 true；一旦有槽位失败立即返回 false—— 无需重新 {@link #wrap}，再次调用本方法即可正确续传。
   * 投递指标在本方法内记：无缓存值记录不投递、不计。
   *
   * @return 所有槽位都处理完时返回 true
   */
  boolean dispatch() {
    if (!dispatchable) {
      return true;
    }

    if (!matchedAnySlot) {
      for (int i = 0, size = slots.size(); i < size; i++) {
        final SinkSlot slot = slots.get(i);
        if (!slot.matches(rawMetadata)) {
          slot.skipUpTo(wrappedPosition);
        }
      }
      return true;
    }

    final ValueType valueType = typedRecord.getValueType();
    metrics.recordPickupLatency(valueType, typedRecord.getTimestamp(), clock.millis());

    while (nextSlot < slots.size()) {
      final SinkSlot slot = slots.get(nextSlot);
      try (final var ignored = metrics.startProcessTimer(valueType, slot.getId())) {
        if (slot.sinkRecord(rawMetadata, typedRecord)) {
          nextSlot++;
        } else {
          return false;
        }
      }
    }
    metrics.recordDelivered(valueType);
    return true;
  }

  /** 丢弃续传点。记录在途期间槽位列表发生变化后必须调用， 否则可能出现槽位被跳过或重复收到同一条记录。 */
  void resetResumePoint() {
    nextSlot = 0;
  }
}
