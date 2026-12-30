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
import io.micrometer.core.instrument.Counter;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.MDC;

/**
 * 平台线程载体：固定线程 + 偷取主循环 + 动态定时 park。
 *
 * <p>主循环：跨线程回调排空 → 时钟步进 + 到期定时器扫描 → 本队列取 cell（空则偷）→ 执行（MDC 注入 actor 上下文）→ 短暂自旋/yield
 * 热窗口后按最早定时器截止时间动态 {@code parkNanos}（无定时器时无限期 park，由 {@code route}/{@code callbacks}/{@code
 * ControlledActorClock}/{@code signalStop} 即时 unpark）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class StealingRunner implements CellRunner {

  private static final int MAX_SPINS = 100;
  private static final int MAX_YIELDS = 100;
  private static final int STEAL_ANY_THRESHOLD = MAX_SPINS + MAX_YIELDS;
  // 非 DefaultActorClock / 非 ControlledActorClock 的自定义测试时钟无 wakeListener 通知，有定时器时封顶 1ms 轮询
  private static final long CUSTOM_CLOCK_MAX_PARK_NANOS = 1_000_000L;

  private final RunnerPool pool;
  private final Thread thread;
  private final RunnerQueue queue = new RunnerQueue();
  private final CallbackQueue callbacks;
  private final TimerHub timers;
  private final BlockingRunner blocking;
  private final ActorClock clock;
  private final boolean defaultOrControlledClock;
  private final Counter stealCounter;
  private final AtomicBoolean parked = new AtomicBoolean();
  private volatile boolean executing;
  private volatile long parkCycles;
  private int idleCount;
  private volatile boolean stopping;

  public StealingRunner(
      final RunnerPool pool,
      final String name,
      final ThreadFactory threadFactory,
      final BlockingRunner blocking,
      final ActorClock sharedClock,
      final SchedulerMetrics metrics,
      final Counter stealCounter) {
    this.pool = pool;
    this.callbacks = new CallbackQueue(this::hint);
    this.timers = new TimerHub(this, metrics);
    this.blocking = blocking;
    this.clock = sharedClock != null ? sharedClock : new DefaultActorClock();
    this.defaultOrControlledClock =
        clock instanceof DefaultActorClock || clock instanceof ControlledActorClock;
    this.stealCounter = stealCounter;
    this.thread = threadFactory.newThread(this::runBody);
    this.thread.setName(name);
  }

  public void start() {
    thread.start();
  }

  public RunnerQueue getQueue() {
    return queue;
  }

  boolean isParked() {
    return parked.get();
  }

  boolean isExecuting() {
    return executing;
  }

  /** 若本 runner 处于 parked 状态，原子清除标记、更新池计数并立即 unpark。 */
  boolean unparkIfParked() {
    if (parked.compareAndSet(true, false)) {
      pool.onRunnerUnparked();
      LockSupport.unpark(thread);
      return true;
    }
    return false;
  }

  long parkCycles() {
    return parkCycles;
  }

  void signalStop() {
    stopping = true;
    hint();
  }

  void join() {
    try {
      thread.join(30_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void runBody() {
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
        clock.update();
        if (!timers.isEmpty()) {
          final long now = clock.getTimeMillis();
          if (timers.nextDeadline() <= now) {
            timers.pollExpired(now, ActorCell::wakeSignal);
          }
        }
        ActorCell cell = queue.poll();
        if (cell == null) {
          cell = steal(idleCount < STEAL_ANY_THRESHOLD);
        }
        if (cell != null) {
          // 取走瞬间原子接管: 关闭 poll→markRunning 窗口, 防 submitter 在窗口内再次入队产生第二份实例。
          // 按门的不变量接管必然成功；失败即协议被破坏，静默丢弃只会让该 cell 无痕地永久停摆，这里直接抛出让载体线程失败
          if (!cell.claimedBy(this)) {
            throw new IllegalStateException(
                "Polled cell '"
                    + cell.getName()
                    + "' is not claimable (gate="
                    + cell.getGate().state()
                    + "): scheduler gate invariant violated");
          }
          executing = true;
          try {
            execute(context, cell);
          } finally {
            executing = false;
          }
          idleCount = 0;
        } else {
          idleWait();
        }
      }
    } finally {
      if (controlledClock != null) {
        controlledClock.unregisterWakeListener(wakeListener);
      }
      CarrierContext.unbind();
    }
  }

  private void idleWait() {
    if (idleCount < MAX_SPINS) {
      idleCount++;
      Thread.onSpinWait();
      return;
    }
    if (idleCount < MAX_SPINS + MAX_YIELDS) {
      idleCount++;
      Thread.yield();
      return;
    }
    parkUntilNextEvent();
  }

  /**
   * 进入深度 park 前先递增池 parkedCount 再 volatile 写 parked=true（StoreLoad 屏障），随后复查全部工作源
   * （关停/回调/本队/同池可窃取任务/到期定时器），封死与并发 route / callbacks.submit 的丢唤醒竞态。
   */
  private void parkUntilNextEvent() {
    pool.onRunnerParked();
    parked.set(true);
    try {
      if (hasWorkBeforePark()) {
        return;
      }
      final long nextDeadline = timers.nextDeadlineMillis();
      if (nextDeadline == Long.MAX_VALUE) {
        parkCycles = parkCycles + 1;
        LockSupport.park();
        return;
      }
      clock.update();
      final long now = clock.getTimeMillis();
      final long waitMillis = nextDeadline - now;
      if (waitMillis <= 0) {
        return;
      }
      final long parkNanos = TimeUnit.MILLISECONDS.toNanos(waitMillis);
      parkCycles = parkCycles + 1;
      if (defaultOrControlledClock) {
        LockSupport.parkNanos(parkNanos);
      } else {
        LockSupport.parkNanos(Math.min(parkNanos, CUSTOM_CLOCK_MAX_PARK_NANOS));
      }
    } finally {
      clearParked();
    }
  }

  private boolean hasWorkBeforePark() {
    return stopping || !callbacks.isEmpty() || !queue.isEmpty() || pool.hasAnyStealableWork(this);
  }

  private void clearParked() {
    if (parked.compareAndSet(true, false)) {
      pool.onRunnerUnparked();
    }
  }

  private ActorCell steal(final boolean busyOnly) {
    final RunnerPool victims = pool;
    final int size = victims.runnerCount();
    if (size <= 1) {
      return null;
    }
    int start = ThreadLocalRandom.current().nextInt(size);
    for (int i = 0; i < size; i++) {
      final StealingRunner victim = victims.runnerAt((start + i) % size);
      if (victim != this && (!busyOnly || victim.isExecuting()) && !victim.queue.isEmpty()) {
        final ActorCell cell = victim.queue.poll();
        if (cell != null) {
          if (stealCounter != null) {
            stealCounter.increment();
          }
          return cell;
        }
      }
    }
    return null;
  }

  private void execute(final CarrierContext context, final ActorCell cell) {
    context.setCurrentControl(cell.getControl());
    final boolean mdcInjected = injectMdc(cell);
    try {
      cell.drain();
    } catch (final Throwable t) {
      // drain 内部已在持门期间处理逃逸异常并释放调度门；此处仅记日志，避免在无门状态下并发修改 cell 或误改他人门状态
      SchedulerLoggers.SCHEDULER_LOGGER.error("Actor '{}' 排空异常逃逸出 drain", cell.getName(), t);
    } finally {
      context.setCurrentControl(null);
      if (mdcInjected) {
        clearMdc();
      }
    }
  }

  private boolean injectMdc(final ActorCell cell) {
    final var context = cell.getContext();
    if (context != null && !context.isEmpty()) {
      MDC.setContextMap(context);
      return true;
    }
    return false;
  }

  private void clearMdc() {
    MDC.clear();
  }

  // ===== CellRunner =====

  @Override
  public TimerHub getTimers() {
    return timers;
  }

  @Override
  public BlockingRunner getBlocking() {
    return blocking;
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
    LockSupport.unpark(thread);
  }

  @Override
  public String getName() {
    return thread.getName();
  }

  ActorClock getClock() {
    return clock;
  }
}
