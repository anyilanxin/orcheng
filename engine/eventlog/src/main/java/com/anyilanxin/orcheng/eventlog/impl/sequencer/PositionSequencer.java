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
package com.anyilanxin.orcheng.eventlog.impl.sequencer;

import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.AppendResult.Appended;
import com.anyilanxin.orcheng.eventlog.AppendResult.Rejected;
import com.anyilanxin.orcheng.eventlog.AppendResult.RejectionReason;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.eventlog.impl.EventLogMetrics;
import com.anyilanxin.orcheng.eventlog.impl.flow.FlowController;
import com.anyilanxin.orcheng.eventlog.serialize.BatchFrame;
import com.anyilanxin.orcheng.eventlog.storage.EventStore;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import java.time.Clock;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 单临界区定序器（{@link EventLogWriter} 实现）。
 *
 * <p>写者线程在<b>锁外</b>预留 44B 帧头空间完成条目区序列化（零阻塞争用），随后在同步临界区内完成「取号 → 写帧头 → 字节预留 → 登记在途 → 存储移交 →
 * 推进取号」。{@link #freeze()} 与 {@link #close()} 同持本锁，提供严格的冻结/关闭排空屏障。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class PositionSequencer implements EventLogWriter {

  private static final Logger LOG = LoggerFactory.getLogger(PositionSequencer.class);
  private static final Rejected[] REJECTED_CACHE = buildRejectedCache();

  private final EventStore store;
  private final FlowController flowControl;
  private final EventLogMetrics metrics;
  private final int maxBatchSize;
  private final Clock wallClock;

  private volatile long nextWritePosition; // 临界区独占写; 提交点前失败不消耗; volatile 供无锁读
  private volatile boolean closed;
  private volatile boolean frozen;

  public PositionSequencer(
      final EventStore store,
      final FlowController flowControl,
      final EventLogMetrics metrics,
      final int maxBatchSize,
      final long initialPosition,
      final Clock wallClock) {
    this.store = store;
    this.flowControl = flowControl;
    this.metrics = metrics;
    this.maxBatchSize = maxBatchSize;
    this.wallClock = wallClock;
    this.nextWritePosition = initialPosition;
  }

  private static Rejected[] buildRejectedCache() {
    final RejectionReason[] reasons = RejectionReason.values();
    final Rejected[] cache = new Rejected[reasons.length];
    for (int i = 0; i < reasons.length; i++) {
      cache[i] = new Rejected(reasons[i]);
    }
    return cache;
  }

  private static Rejected rejected(final RejectionReason reason) {
    return REJECTED_CACHE[reason.ordinal()];
  }

  @Override
  public synchronized void freeze() {
    frozen = true;
  }

  @Override
  public synchronized void unfreeze() {
    frozen = false;
  }

  @Override
  public boolean isFrozen() {
    return frozen;
  }

  public long getLastWrittenPosition() {
    // 已定序水位（含已定序未提交的尾巴）：调用方须与写入同线程或接受水位的轻微时滞
    return nextWritePosition - 1;
  }

  @Override
  public AppendResult tryAppend(final WriteContext context, final AppendEntry entry) {
    if (closed) {
      metrics.incRejected(context, RejectionReason.CLOSED);
      return rejected(RejectionReason.CLOSED);
    }
    if (frozen && !allowedWhileFrozen(context)) {
      metrics.incRejected(context, RejectionReason.FROZEN);
      return rejected(RejectionReason.FROZEN);
    }
    if (entry == null) {
      metrics.incRejectedInvalid();
      metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
      return rejected(RejectionReason.INVALID_ARGUMENT);
    }
    return tryAppendPrepared(context, entry, null, 1, -1);
  }

  @Override
  public AppendResult tryAppend(final WriteContext context, final List<AppendEntry> entries) {
    return tryAppend(context, entries, -1);
  }

  @Override
  public AppendResult tryAppend(
      final WriteContext context, final List<AppendEntry> entries, final long sourcePosition) {
    if (closed) {
      metrics.incRejected(context, RejectionReason.CLOSED);
      return rejected(RejectionReason.CLOSED);
    }
    if (frozen && !allowedWhileFrozen(context)) {
      // 数据手术冻结：停一切外部与定时写者，仅放行引擎处理写入（跑干在途命令链）与内部补写
      metrics.incRejected(context, RejectionReason.FROZEN);
      return rejected(RejectionReason.FROZEN);
    }
    if (entries == null || entries.isEmpty()) {
      metrics.incRejectedInvalid();
      metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
      return rejected(RejectionReason.INVALID_ARGUMENT);
    }
    return tryAppendPrepared(context, null, entries, entries.size(), sourcePosition);
  }

  private AppendResult tryAppendPrepared(
      final WriteContext context,
      final AppendEntry singleEntry,
      final List<AppendEntry> entries,
      final int count,
      final long sourcePosition) {
    // 准入在锁外: 拒绝时零状态; try/finally 确保未进入 onAppend 的所有异常/拒绝路径归还窗口占位
    final RejectionReason admission = flowControl.tryAcquire(context);
    if (admission != null) {
      metrics.incRejected(context, admission);
      return rejected(admission);
    }
    boolean handedOff = false;
    try {
      // 条目区序列化与帧缓冲分配完全置于全局定序锁外
      final int entriesLen;
      final UnsafeBuffer frameBuffer;
      try {
        entriesLen =
            singleEntry != null
                ? BatchFrame.entryLength(singleEntry)
                : BatchFrame.entriesLength(entries);
        if (BatchFrame.FIXED_HEADER_BYTES + 1L + entriesLen > maxBatchSize) {
          metrics.incRejectedInvalid();
          metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
          return rejected(RejectionReason.INVALID_ARGUMENT);
        }
        frameBuffer = new UnsafeBuffer(new byte[BatchFrame.MAX_HEADER_BYTES + entriesLen]);
        if (singleEntry != null) {
          BatchFrame.serializeEntry(frameBuffer, BatchFrame.MAX_HEADER_BYTES, singleEntry);
        } else {
          BatchFrame.serializeEntries(frameBuffer, BatchFrame.MAX_HEADER_BYTES, entries);
        }
      } catch (final RuntimeException e) {
        LOG.warn("批帧预序列化失败, 本批未入日志", e);
        metrics.incRejectedInvalid();
        metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
        return rejected(RejectionReason.INVALID_ARGUMENT);
      }

      final boolean[] admissionHandedOff = {false};
      final AppendResult result =
          appendUnderLock(
              context, frameBuffer, entriesLen, count, sourcePosition, admissionHandedOff);
      if (admissionHandedOff[0]) {
        handedOff = true;
      }
      if (result instanceof Appended) {
        metrics.incAppended();
        metrics.incAppended(context, count);
      }
      return result;
    } finally {
      if (!handedOff) {
        flowControl.abandonAdmission(context);
      }
    }
  }

  @Override
  public boolean canAppend(
      final WriteContext context, final int entryCount, final int batchSizeBytes) {
    return !closed
        && (!frozen || allowedWhileFrozen(context))
        && batchSizeBytes <= maxBatchSize
        && flowControl.canAcquire(context, batchSizeBytes);
  }

  @Override
  public synchronized void close() {
    closed = true;
  }

  private static boolean allowedWhileFrozen(final WriteContext context) {
    return context == WriteContext.PROCESSING_RESULT || context == WriteContext.INTERNAL;
  }

  /** 单临界区提交：仅完成状态校验、取号、回填帧头（≤44B）、字节预留与移交存储。 */
  private synchronized AppendResult appendUnderLock(
      final WriteContext context,
      final UnsafeBuffer frameBuffer,
      final int entriesLen,
      final int count,
      final long sourcePosition,
      final boolean[] admissionHandedOff) {
    if (closed) {
      metrics.incRejected(context, RejectionReason.CLOSED);
      return rejected(RejectionReason.CLOSED);
    }
    if (frozen && !allowedWhileFrozen(context)) {
      metrics.incRejected(context, RejectionReason.FROZEN);
      return rejected(RejectionReason.FROZEN);
    }
    final long first = nextWritePosition;
    final long last = first + count - 1;
    final long timestamp = wallClock.millis();
    final int headerStart;
    try {
      headerStart =
          BatchFrame.writeHeaderBeforeEntries(
              frameBuffer,
              BatchFrame.MAX_HEADER_BYTES,
              entriesLen,
              first,
              count,
              sourcePosition,
              timestamp);
    } catch (final RuntimeException e) {
      LOG.warn("批帧头编码失败, 本批未入日志: [{}, {}]", first, last, e);
      metrics.incRejectedInvalid();
      metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
      return rejected(RejectionReason.INVALID_ARGUMENT);
    }
    final int frameLength = BatchFrame.MAX_HEADER_BYTES + entriesLen - headerStart;
    if (frameLength > maxBatchSize) {
      metrics.incRejectedInvalid();
      metrics.incRejected(context, RejectionReason.INVALID_ARGUMENT);
      return rejected(RejectionReason.INVALID_ARGUMENT);
    }
    // 窗口或字节上限任一生效即需登记在途环以便释放归还
    final boolean tracked = context == WriteContext.USER_COMMAND && flowControl.trackingActive();
    if (tracked && !flowControl.tryReserveBytes(frameLength)) {
      metrics.incRejected(context, RejectionReason.REQUEST_WINDOW_EXHAUSTED);
      return rejected(RejectionReason.REQUEST_WINDOW_EXHAUSTED);
    }

    // 递交点: 登记 → 移交 → 推进取号; 移交前失败须回滚字节预留
    try {
      flowControl.onAppend(first, last, count, tracked, frameLength);
    } catch (final Throwable t) {
      if (tracked) {
        flowControl.refundBytes(frameLength);
      }
      throw t;
    }
    // onAppend 已完成在途环与窗口移交，外层 finally 不得再次 abandonAdmission，防止双扣 AimdWindow.inflight
    admissionHandedOff[0] = true;
    try {
      store.append(
          first,
          last,
          new DirectBufferWriter().wrap(frameBuffer, headerStart, frameLength),
          flowControl);
    } catch (final RuntimeException e) {
      // 存储契约: onFailure 后该批永不 onCommit, 区间烧毁, 读者容忍 gap
      LOG.warn("存储移交同步失败, 烧毁区间 [{}, {}]", first, last, e);
      flowControl.onFailure(last, count, e);
      nextWritePosition = last + 1;
      metrics.incRejected(context, RejectionReason.STORAGE_FAILURE);
      return rejected(RejectionReason.STORAGE_FAILURE);
    } catch (final Error err) {
      LOG.error("存储移交抛出 Error, 烧毁区间 [{}, {}]", first, last, err);
      flowControl.onFailure(last, count, err);
      nextWritePosition = last + 1;
      throw err;
    }
    nextWritePosition = last + 1;
    return new Appended(first, last);
  }
}
