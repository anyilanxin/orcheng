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
package com.anyilanxin.orcheng.actor.runtime.core;

import com.anyilanxin.orcheng.actor.runtime.SchedulerLoggers;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import com.anyilanxin.orcheng.actor.runtime.clock.ControlledActorClock;
import com.anyilanxin.orcheng.actor.runtime.clock.DefaultActorClock;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.MDC;

/**
 * 虚拟线程载体：每 cell 绑定一条虚拟线程, 无偷取。gate WAKING_UP 时接管执行; cell 终态（CLOSED/FAILED）且休眠后退出线程。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class VirtualCarrier implements CellRunner, Runnable {

  private static final TimerHub.ActorCellWaker WAKE_SIGNAL = ActorCell::wakeSignal;

  private final VirtualPool pool;
  private final ActorCell cell;
  private final CallbackQueue callbacks;
  private final TimerHub timers;
  private final ActorClock clock;
  private volatile Thread thread;
  private volatile boolean stopping;
  private final AtomicBoolean started = new AtomicBoolean();

  public VirtualCarrier(
      final VirtualPool pool, final ActorCell cell, final ActorClock sharedClock) {
    this.pool = pool;
    this.cell = cell;
    this.callbacks = new CallbackQueue(this::hint);
    this.timers = new TimerHub(this, pool.getMetrics());
    this.clock = sharedClock != null ? sharedClock : new DefaultActorClock();
  }

  public void start() {
    if (started.compareAndSet(false, true)) {
      final Thread vt =
          Thread.ofVirtual().name("orcheng-vt-actor-" + cell.getName()).unstarted(this);
      thread = vt;
      vt.start();
    }
  }

  void signalStop() {
    stopping = true;
    hint();
  }

  void join() {
    final Thread t = thread;
    if (t != null) {
      try {
        t.join(30_000);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public void run() {
    final var context = CarrierContext.bind(clock);
    final ControlledActorClock controlledClock =
        clock instanceof final ControlledActorClock cc ? cc : null;
    final Runnable wakeListener = this::hint;
    if (controlledClock != null) {
      controlledClock.registerWakeListener(wakeListener);
    }
    try {
      while (!stopping) {
        callbacks.drain();
        if (!timers.isEmpty()) {
          final long now = clock.updateAndGetTimeMillis();
          if (timers.nextDeadline() <= now) {
            timers.pollExpired(now, WAKE_SIGNAL);
          }
        } else {
          clock.update();
        }
        final int gate = cell.getGate().state();
        if (gate == SchedulingGate.WAKING_UP && cell.claimedBy(this)) {
          context.setCurrentControl(cell.getControl());
          final boolean mdcInjected = injectMdc();
          try {
            cell.drain();
          } catch (final Throwable t) {
            // drain 内部已在持门期间处理逃逸异常并释放调度门；此处仅记日志，避免在无门状态下并发修改 cell 或误改他人门状态
            SchedulerLoggers.SCHEDULER_LOGGER.error("Actor '{}' 排空异常逃逸出 drain", cell.getName(), t);
          } finally {
            context.setCurrentControl(null);
            if (mdcInjected) {
              MDC.clear();
            }
          }
          final Phases phase = cell.getPhase();
          if (phase.isTerminal() && cell.getGate().state() == SchedulingGate.WAITING) {
            break; // CLOSED/FAILED 且已休眠 → 退线程
          }
          continue;
        }
        parkUntilNextEvent();
      }
    } finally {
      if (controlledClock != null) {
        controlledClock.unregisterWakeListener(wakeListener);
      }
      CarrierContext.unbind();
      // 退出即从池中移除, 否则 carriers 随历史 actor 无界增长, 且死载体无法重启;
      // 移除后再复查调度门: 若此刻 gate 已被置 WAKING_UP（唤醒路由到了本垂死载体）,
      // 该唤醒会随线程消亡而丢失——须重新路由让池创建新载体接手
      pool.onCarrierExited(this);
    }
  }

  /**
   * 无工作: park 至最早定时器到期, 无定时器则无限期——所有事件源（gate 路由、跨线程回调、关停） 都经 hint() unpark 唤醒。取代旧的 1ms 轮询（万个空闲虚拟
   * actor 会造成每秒千万次唤醒风暴）。
   */
  private void parkUntilNextEvent() {
    final long nextDeadline = timers.nextDeadlineMillis();
    if (nextDeadline == Long.MAX_VALUE) {
      LockSupport.parkNanos(Long.MAX_VALUE);
      return;
    }
    final long now = clock.getTimeMillis();
    final long waitMillis = nextDeadline - now;
    if (waitMillis > 0) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(waitMillis));
    } else {
      timers.pollExpired(now, WAKE_SIGNAL);
    }
  }

  private boolean injectMdc() {
    final Map<String, String> ctx = cell.getMdcContext();
    if (ctx != null) {
      MDC.setContextMap(ctx);
      return true;
    }
    return false;
  }

  // ===== CellRunner =====

  @Override
  public TimerHub getTimers() {
    return timers;
  }

  @Override
  public BlockingRunner getBlocking() {
    return pool.getBlocking();
  }

  @Override
  public CallbackQueue getCallbacks() {
    return callbacks;
  }

  @Override
  public boolean isOnOwnerThread() {
    return Thread.currentThread() == thread;
  }

  @Override
  public void hint() {
    final Thread t = thread;
    if (t != null) {
      LockSupport.unpark(t);
    }
  }

  @Override
  public String getName() {
    return "vt-" + cell.getName();
  }

  ActorCell getCell() {
    return cell;
  }
}
