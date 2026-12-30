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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.eventlog.impl;

import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_BURNED_POSITIONS;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_CONTEXT_COUNT;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_CONTEXT_ENTRIES;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_CONTEXT_REJECTED;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_COUNT;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_REJECTED_BYTES;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_REJECTED_INVALID;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.APPEND_REJECTED_WINDOW;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.COMMIT_COUNT;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.FLOW_EVICTED;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.FLOW_INFLIGHT;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.FLOW_INFLIGHT_BYTES;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.FLOW_WINDOW;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.POSITION_COMMITTED;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.POSITION_PROCESSED;
import static com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc.POSITION_WRITTEN;

import com.anyilanxin.orcheng.eventlog.AppendResult.RejectionReason;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * 指标绑定（前缀 {@code eventlog.}，registry 为 null 时全部 no-op——测试零依赖）。 指标名/类型/描述的单一事实源见 {@link
 * EventLogMetricsDoc}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class EventLogMetrics implements AutoCloseable {

  private static final EventLogMetrics NOOP = new EventLogMetrics(null, "noop", -1);
  private static final int CONTEXT_COUNT = WriteContext.values().length;
  private static final int REASON_COUNT = RejectionReason.values().length;

  private final MeterRegistry registry;
  private final String logTag;
  private final String partitionTag;

  private final Counter appended;
  private final Counter rejectedWindow;
  private final Counter rejectedBytes;
  private final Counter rejectedInvalid;
  private final Counter burned;
  private final Counter commitCount;
  private final Counter evicted;
  // 按 WriteContext / RejectionReason ordinal 索引的定长原子引用数组（满足 JMM 安全发布且零 CHM 查找）
  private final AtomicReferenceArray<Counter> contextAppended =
      new AtomicReferenceArray<>(CONTEXT_COUNT);
  private final AtomicReferenceArray<Counter> contextEntries =
      new AtomicReferenceArray<>(CONTEXT_COUNT);
  private final AtomicReferenceArray<Counter> contextRejected =
      new AtomicReferenceArray<>(CONTEXT_COUNT * REASON_COUNT);
  private final Gauge[] gauges = new Gauge[6];
  private final AtomicLong lastWritten = new AtomicLong();
  private final AtomicLong lastCommitted = new AtomicLong();
  private final AtomicLong lastProcessed = new AtomicLong();
  private final AtomicLong windowGauge = new AtomicLong();
  private final AtomicLong inflightGauge = new AtomicLong();
  private final AtomicLong inflightBytesGauge = new AtomicLong();

  public static EventLogMetrics noop() {
    return NOOP;
  }

  public EventLogMetrics(
      final MeterRegistry registry, final String logName, final int partitionId) {
    this.registry = registry;
    this.logTag = logName;
    this.partitionTag = String.valueOf(partitionId);
    if (registry == null) {
      appended =
          rejectedWindow = rejectedBytes = rejectedInvalid = burned = commitCount = evicted = null;
      return;
    }
    final String[] tags = {"log", logName, "partition", String.valueOf(partitionId)};
    appended = counter(APPEND_COUNT, tags);
    rejectedWindow = counter(APPEND_REJECTED_WINDOW, tags);
    rejectedBytes = counter(APPEND_REJECTED_BYTES, tags);
    rejectedInvalid = counter(APPEND_REJECTED_INVALID, tags);
    burned = counter(APPEND_BURNED_POSITIONS, tags);
    commitCount = counter(COMMIT_COUNT, tags);
    evicted = counter(FLOW_EVICTED, tags);
    gauges[0] = gauge(POSITION_WRITTEN, lastWritten);
    gauges[1] = gauge(POSITION_COMMITTED, lastCommitted);
    gauges[2] = gauge(POSITION_PROCESSED, lastProcessed);
    gauges[3] = gauge(FLOW_WINDOW, windowGauge);
    gauges[4] = gauge(FLOW_INFLIGHT, inflightGauge);
    gauges[5] = gauge(FLOW_INFLIGHT_BYTES, inflightBytesGauge);
  }

  private Counter counter(
      final com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc doc, final String... tags) {
    return Counter.builder(doc.getName())
        .tags(tags)
        .description(doc.getDescription())
        .register(registry);
  }

  private Gauge gauge(
      final com.anyilanxin.orcheng.eventlog.impl.EventLogMetricsDoc doc, final AtomicLong value) {
    return Gauge.builder(doc.getName(), value, AtomicLong::doubleValue)
        .tags("log", logTag, "partition", partitionTag)
        .description(doc.getDescription())
        .register(registry);
  }

  @Override
  public void close() {
    if (registry == null) {
      return;
    }
    for (final Gauge g : gauges) {
      if (g != null) {
        registry.remove(g);
      }
    }
  }

  public void incAppended() {
    if (appended != null) {
      appended.increment();
    }
  }

  /** 按 {@link WriteContext} 维度记录成功追加（批数 + 条目数） */
  public void incAppended(final WriteContext context, final int entryCount) {
    if (registry == null) {
      return;
    }
    final int idx = context.ordinal();
    Counter countCounter = contextAppended.get(idx);
    Counter entriesCounter = contextEntries.get(idx);
    if (countCounter == null || entriesCounter == null) {
      synchronized (contextAppended) {
        countCounter = contextAppended.get(idx);
        if (countCounter == null) {
          countCounter =
              Counter.builder(APPEND_CONTEXT_COUNT.getName())
                  .tags("log", logTag, "partition", partitionTag, "context", context.name())
                  .description(APPEND_CONTEXT_COUNT.getDescription())
                  .register(registry);
          contextAppended.set(idx, countCounter);
        }
        entriesCounter = contextEntries.get(idx);
        if (entriesCounter == null) {
          entriesCounter =
              Counter.builder(APPEND_CONTEXT_ENTRIES.getName())
                  .tags("log", logTag, "partition", partitionTag, "context", context.name())
                  .description(APPEND_CONTEXT_ENTRIES.getDescription())
                  .register(registry);
          contextEntries.set(idx, entriesCounter);
        }
      }
    }
    countCounter.increment();
    entriesCounter.increment(entryCount);
  }

  /** 按 {@link WriteContext} + 拒绝原因维度记录拒绝 */
  public void incRejected(final WriteContext context, final RejectionReason reason) {
    if (registry == null) {
      return;
    }
    final int flatIdx = context.ordinal() * REASON_COUNT + reason.ordinal();
    Counter counter = contextRejected.get(flatIdx);
    if (counter == null) {
      synchronized (contextRejected) {
        counter = contextRejected.get(flatIdx);
        if (counter == null) {
          counter =
              Counter.builder(APPEND_CONTEXT_REJECTED.getName())
                  .tags(
                      "log",
                      logTag,
                      "partition",
                      partitionTag,
                      "context",
                      context.name(),
                      "reason",
                      reason.name())
                  .description(APPEND_CONTEXT_REJECTED.getDescription())
                  .register(registry);
          contextRejected.set(flatIdx, counter);
        }
      }
    }
    counter.increment();
  }

  public void incRejectedWindow() {
    if (rejectedWindow != null) {
      rejectedWindow.increment();
    }
  }

  public void incRejectedBytes() {
    if (rejectedBytes != null) {
      rejectedBytes.increment();
    }
  }

  public void incRejectedInvalid() {
    if (rejectedInvalid != null) {
      rejectedInvalid.increment();
    }
  }

  public void incBurned(final long positions) {
    if (burned != null) {
      burned.increment(positions);
    }
  }

  public void incCommit() {
    if (commitCount != null) {
      commitCount.increment();
    }
  }

  public void incEvicted(final long batches) {
    if (evicted != null) {
      evicted.increment(batches);
    }
  }

  public void lastWritten(final long position) {
    lastWritten.set(position);
  }

  public void lastCommitted(final long position) {
    lastCommitted.set(position);
  }

  public void lastProcessed(final long position) {
    lastProcessed.set(position);
  }

  public void window(final int window) {
    windowGauge.set(window);
  }

  public void inflight(final int inflight) {
    inflightGauge.set(inflight);
  }

  public void inflightBytes(final long bytes) {
    inflightBytesGauge.set(bytes);
  }
}
