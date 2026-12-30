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
package com.anyilanxin.orcheng.eventlog.impl.flow;

import com.anyilanxin.orcheng.eventlog.AppendResult.RejectionReason;
import com.anyilanxin.orcheng.eventlog.CommitAwaitable;
import com.anyilanxin.orcheng.eventlog.FlowControlParams;
import com.anyilanxin.orcheng.eventlog.LogFlowControl;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.eventlog.impl.EventLogMetrics;
import com.anyilanxin.orcheng.eventlog.storage.EventStore.AppendListener;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 流量控制聚合体：AIMD 窗口 + 在途 FIFO 环 + 三态水位（written/committed/processed）。
 *
 * <p>仅 {@link WriteContext#USER_COMMAND} 受背压窗口与在途字节上限约束；非用户上下文与流控零耦合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class FlowController implements LogFlowControl, AppendListener {

  private final LongSupplier nanoClock;
  private final EventLogMetrics metrics;
  private final AimdWindow window; // null = 窗口关闭
  private final long byteCeiling; // <= 0 = 在途字节维度关闭
  private final AtomicLong reservedBytes = new AtomicLong();
  private final InflightRing inflight;

  /** 当前在途最老批的 lastPosition；无在途批时为 {@link Long#MAX_VALUE}（无锁快返） */
  private volatile long oldestInflightPosition = Long.MAX_VALUE;

  private final AtomicLong lastWritten = new AtomicLong();
  private final AtomicLong lastCommitted = new AtomicLong();
  private final AtomicLong lastProcessed = new AtomicLong();
  private final OrderedCommitGate commitGate = new OrderedCommitGate(lastCommitted);

  public FlowController(
      final FlowControlParams params, final LongSupplier nanoClock, final EventLogMetrics metrics) {
    this.nanoClock = nanoClock;
    this.metrics = metrics;
    this.byteCeiling = params.maxInflightBytes();
    this.window =
        params.aimdEnabled()
            ? new AimdWindow(
                params.requestWindowInitial(),
                params.requestWindowMin(),
                params.requestWindowMax(),
                params.rttTolerance())
            : null;
    // 初始容量封顶 4096（如 AIMD 上限为 Integer.MAX_VALUE 时不能预分配 GB 级数组），满容由 InflightRing 自动倍增
    final int ringInit = params.aimdEnabled() ? Math.min(params.requestWindowMax(), 4096) : 1024;
    this.inflight = new InflightRing(ringInit);
  }

  /**
   * 流量准入（定序前调用；拒绝时不产生任何状态）。仅 USER_COMMAND 消耗窗口占位（每批 1 个）； 内部上下文直接放行。
   *
   * @return null 表示放行，否则拒绝原因
   */
  public RejectionReason tryAcquire(final WriteContext context) {
    if (context != WriteContext.USER_COMMAND) {
      return null;
    }
    if (window != null && !window.tryAcquire()) {
      metrics.incRejectedWindow();
      return RejectionReason.REQUEST_WINDOW_EXHAUSTED;
    }
    return null;
  }

  /**
   * 在途字节预留（定序临界区内、帧长算出后调用；仅 USER_COMMAND 语境下的批次维度）。 与批数窗口并立：任一维度超限即拒绝，拒绝原因复用窗口耗尽语义。
   *
   * @return true 表示放行（或维度关闭直通），false 表示在途字节超限
   */
  public boolean tryReserveBytes(final int frameBytes) {
    if (byteCeiling <= 0) {
      return true;
    }
    while (true) {
      final long current = reservedBytes.get();
      if (current + frameBytes > byteCeiling) {
        metrics.incRejectedBytes();
        return false;
      }
      if (reservedBytes.compareAndSet(current, current + frameBytes)) {
        return true;
      }
    }
  }

  /** 预留后未入日志的归还（临界区内序列化失败等路径） */
  public void refundBytes(final int frameBytes) {
    if (byteCeiling > 0 && frameBytes > 0) {
      reservedBytes.addAndGet(-frameBytes);
    }
  }

  /** 非破坏性余量探测 */
  public boolean canAcquire(final WriteContext context) {
    if (context != WriteContext.USER_COMMAND) {
      return true;
    }
    return window == null || window.inflight() < window.window();
  }

  /** 非破坏性余量探测（批数 + 字节双维度；字节上限开启时独立生效） */
  public boolean canAcquire(final WriteContext context, final int batchSizeBytes) {
    if (context != WriteContext.USER_COMMAND) {
      return true;
    }
    if (!canAcquire(context)) {
      return false;
    }
    if (byteCeiling <= 0) {
      return true;
    }
    return reservedBytes.get() + batchSizeBytes <= byteCeiling;
  }

  /** AIMD 窗口是否生效 */
  public boolean windowActive() {
    return window != null && window.enabled();
  }

  /** 批数窗口或字节上限任一生效即需登记在途环以便释放归还 */
  public boolean trackingActive() {
    return windowActive() || byteCeiling > 0;
  }

  /** 准入放行后未入日志的归还路径（临界区内拒绝）: 仅归还窗口占位, 不触在途环 */
  public void abandonAdmission(final WriteContext context) {
    if (context == WriteContext.USER_COMMAND && window != null) {
      window.release();
    }
  }

  /**
   * 已定序（提交路径按序调用）。仅 {@code tracked=true}（持背压占位或字节预留）的批次登记在途环； 内部上下文批次与流控零耦合——不登记、无生命周期、永不因流控状态失败。
   */
  public void onAppend(
      final long firstPosition,
      final long lastPosition,
      final int entryCount,
      final boolean tracked,
      final int frameBytes) {
    if (tracked) {
      synchronized (inflight) {
        inflight.add(lastPosition, nanoClock.getAsLong(), frameBytes, entryCount);
        oldestInflightPosition = inflight.oldestPosition();
      }
    }
    if (window != null) {
      metrics.window(window.window());
      metrics.inflight(window.inflight());
    }
    if (byteCeiling > 0) {
      metrics.inflightBytes(reservedBytes.get());
    }
  }

  /** 测试专用: 窗口在途计数直读 */
  int windowInflight() {
    return window != null ? window.inflight() : 0;
  }

  // ===== 存储回调（提交序） =====

  @Override
  public void onWrite(final long index, final long lastPosition) {
    maxCas(lastWritten, lastPosition);
    metrics.lastWritten(lastWritten.get());
  }

  @Override
  public void onCommit(final long index, final long lastPosition) {
    maxCas(lastCommitted, lastPosition);
    metrics.lastCommitted(lastCommitted.get());
    metrics.incCommit();
    commitGate.advance(lastPosition);
  }

  /** Follower 提交回调推进水位与等待门（不重复计入 Leader commit 次数） */
  public void onExternalCommit(final long committedPosition) {
    if (committedPosition <= lastCommitted.get()) {
      return;
    }
    maxCas(lastCommitted, committedPosition);
    metrics.lastCommitted(lastCommitted.get());
    commitGate.advance(committedPosition);
  }

  @Override
  public void onFailure(final long lastPosition, final Throwable cause) {
    onFailureInternal(lastPosition, -1);
  }

  /** 同步提交失败入口：直接透传本批真实 entryCount 供 burn 指标精确计数 */
  public void onFailure(final long lastPosition, final int entryCount, final Throwable cause) {
    onFailureInternal(lastPosition, entryCount);
  }

  private void onFailureInternal(final long lastPosition, final int knownEntryCount) {
    final boolean released;
    final int bytes;
    final int burnedEntries;
    synchronized (inflight) {
      released = inflight.releaseExact(lastPosition);
      if (released) {
        bytes = inflight.lastPoppedFrameBytes();
        burnedEntries = knownEntryCount > 0 ? knownEntryCount : inflight.lastPoppedEntryCount();
        oldestInflightPosition = inflight.oldestPosition();
      } else {
        bytes = 0;
        burnedEntries = knownEntryCount > 0 ? knownEntryCount : 1;
      }
    }
    if (released) {
      if (window != null) {
        window.release();
      }
      refundBytes(bytes);
    }
    metrics.incBurned(burnedEntries);
    if (window != null) {
      metrics.inflight(window.inflight());
    }
    if (byteCeiling > 0) {
      metrics.inflightBytes(reservedBytes.get());
    }
  }

  // ===== 消费侧 =====

  @Override
  public void onProcessed(final long position) {
    if (position >= oldestInflightPosition) {
      releaseUpTo(position, true);
      if (window != null) {
        metrics.window(window.window());
        metrics.inflight(window.inflight());
      }
    }
    maxCas(lastProcessed, position);
    metrics.lastProcessed(lastProcessed.get());
  }

  @Override
  public long lastWrittenPosition() {
    return lastWritten.get();
  }

  @Override
  public long lastCommittedPosition() {
    return lastCommitted.get();
  }

  @Override
  public long lastProcessedPosition() {
    return lastProcessed.get();
  }

  /** 注册提交位置等待：目标 position 提交到位（{@code lastCommittedPosition >= position}）后触发动作（至多一次） */
  public CommitAwaitable awaitCommit(final long position, final Runnable action) {
    return commitGate.await(position, action);
  }

  /** 关闭时全量释放（防泄漏）；未触发的提交等待全部作废 */
  public void releaseAll() {
    releaseUpTo(Long.MAX_VALUE, false);
    commitGate.close();
  }

  /** 打开期播种水位（恢复出的 lastPosition 视为已提交持久前缀） */
  public void seedPositions(final long lastPosition) {
    maxCas(lastWritten, lastPosition);
    maxCas(lastCommitted, lastPosition);
  }

  /** 释放 position 之前所有在途批（逐批归还占位与字节预留; processed 时采样 RTT） */
  private void releaseUpTo(final long position, final boolean processed) {
    boolean releasedAny = false;
    synchronized (inflight) {
      while (inflight.popUpTo(position)) {
        releasedAny = true;
        if (window != null) {
          if (processed) {
            final long appendedAt = inflight.lastPoppedAppendedAtNanos();
            window.onSuccess(appendedAt < 0 ? 0 : nanoClock.getAsLong() - appendedAt);
          } else {
            window.release();
          }
        }
        refundBytes(inflight.lastPoppedFrameBytes());
      }
      oldestInflightPosition = inflight.oldestPosition();
    }
    if (releasedAny && byteCeiling > 0) {
      metrics.inflightBytes(reservedBytes.get());
    }
  }

  private static void maxCas(final AtomicLong target, final long value) {
    long current;
    do {
      current = target.get();
      if (current >= value) {
        return;
      }
    } while (!target.compareAndSet(current, value));
  }
}
