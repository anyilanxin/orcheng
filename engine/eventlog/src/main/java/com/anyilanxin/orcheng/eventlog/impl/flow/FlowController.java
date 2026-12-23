/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
import com.anyilanxin.orcheng.eventlog.storage.EventStore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 流控总控：三态水位（append→write→commit→processed）+ AIMD 在途窗口背压（唯一准入控制，仅约束 {@link
 * WriteContext#USER_COMMAND}；内部上下文零耦合）。
 *
 * <p>线程契约（各路径单线程或顺序化，热路径零分配）：
 *
 * <ul>
 *   <li>{@code tryAcquire/onAppend}：定序提交路径（firstPosition 升序串行）
 *   <li>{@code onWrite/onCommit/onFailure}：存储回调线程（提交序）
 *   <li>{@code onProcessed}：处理 actor（单线程）
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class FlowController implements LogFlowControl, EventStore.AppendListener {

  private final AimdWindow window;
  private final InflightRing inflight = new InflightRing();
  private final LongSupplier nanoClock;
  private final EventLogMetrics metrics;

  /** 在途字节上限（0 或负＝维度关闭，预留/归还全部直通） */
  private final long byteCeiling;

  private final AtomicLong reservedBytes = new AtomicLong();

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
    if (byteCeiling > 0) {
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

  /** 非破坏性余量探测（批数 + 字节双维度；字节维度与窗口同语境，关闭时只看批数） */
  public boolean canAcquire(final WriteContext context, final int batchSizeBytes) {
    if (context != WriteContext.USER_COMMAND) {
      return true;
    }
    if (!canAcquire(context)) {
      return false;
    }
    if (byteCeiling <= 0 || !windowActive()) {
      return true;
    }
    return reservedBytes.get() + batchSizeBytes <= byteCeiling;
  }

  /** AIMD 窗口是否生效（定序器据此决定登记标志） */
  public boolean windowActive() {
    return window != null && window.enabled();
  }

  /** 准入放行后未入日志的归还路径（临界区内拒绝）: 仅归还窗口占位, 不触在途环 */
  public void abandonAdmission(final WriteContext context) {
    if (context == WriteContext.USER_COMMAND && window != null) {
      window.release();
    }
  }

  /**
   * 已定序（提交路径按序调用）。仅 {@code windowTaken=true}（持背压占位）的批次登记在途环（字节预留已在准入点完成，此处登记字节数供释放归还）；
   * 内部上下文批次与流控零耦合——不登记、无生命周期、永不因流控状态失败。
   */
  public void onAppend(
      final long firstPosition,
      final long lastPosition,
      final int entryCount,
      final boolean windowTaken,
      final int frameBytes) {
    if (windowTaken) {
      final long displaced;
      final int displacedBytes;
      synchronized (inflight) {
        // 兜底（窗口上限 ≥ 环容量等极端配置）: 同槽覆盖驱逐而非失败, 被驱逐者占位与字节预留保守归还
        displaced = inflight.add(lastPosition, nanoClock.getAsLong(), frameBytes);
        displacedBytes = displaced >= 0 ? inflight.lastDisplacedBytes() : 0;
      }
      if (displaced >= 0) {
        metrics.incEvicted(1);
        window.release();
        refundBytes(displacedBytes);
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
    synchronized (inflight) {
      inflight.markWritten(lastPosition);
    }
    maxCas(lastWritten, lastPosition);
    metrics.lastWritten(lastWritten.get());
  }

  @Override
  public void onCommit(final long index, final long lastPosition) {
    synchronized (inflight) {
      inflight.markCommitted(lastPosition);
    }
    maxCas(lastCommitted, lastPosition);
    metrics.lastCommitted(lastCommitted.get());
    metrics.incCommit();
    commitGate.advance(lastPosition);
  }

  @Override
  public void onFailure(final long lastPosition, final Throwable cause) {
    // 仅精确释放失败单批（避免误杀 < lastPosition 尚未处理的正常在途批）
    final boolean released;
    final int bytes;
    synchronized (inflight) {
      released = inflight.isActive(lastPosition);
      if (released) {
        bytes = inflight.frameBytesOf(lastPosition);
        inflight.release(lastPosition);
      } else {
        bytes = 0;
      }
    }
    if (released && window != null) {
      window.release();
      refundBytes(bytes);
    }
    metrics.incBurned(1);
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
    releaseUpTo(position, true);
    maxCas(lastProcessed, position);
    metrics.lastProcessed(lastProcessed.get());
    if (window != null) {
      metrics.inflight(window.inflight());
    }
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

  /** 释放 position 之前所有在途批（环内仅含窗口批次，逐批归还占位与字节预留; processed 时采样 RTT） */
  private void releaseUpTo(final long position, final boolean processed) {
    synchronized (inflight) {
      long next = inflight.nextActive(Long.MIN_VALUE);
      while (next != Long.MAX_VALUE && next <= position) {
        if (window != null) {
          if (processed) {
            final long appendedAt = inflight.appendedAt(next);
            window.onSuccess(appendedAt < 0 ? 0 : nanoClock.getAsLong() - appendedAt);
          } else {
            window.release();
          }
        }
        refundBytes(inflight.frameBytesOf(next));
        inflight.release(next);
        inflight.advanceReleasedBelow(next);
        next = inflight.nextActive(next + 1);
      }
      if (position > Long.MIN_VALUE && position != Long.MAX_VALUE) {
        inflight.advanceReleasedBelow(position);
      }
    }
    if (byteCeiling > 0) {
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
