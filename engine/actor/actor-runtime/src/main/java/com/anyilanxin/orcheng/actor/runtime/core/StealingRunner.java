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
import com.anyilanxin.orcheng.actor.runtime.clock.DefaultActorClock;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.slf4j.MDC;

/**
 * 平台线程载体：固定线程 + 偷取主循环。
 *
 * <p>主循环：跨线程回调排空 → 时钟步进 + 到期定时器扫描 → 本队列取 cell（空则偷）→ 执行 （MDC 注入 actor 上下文）→ idle 退避。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class StealingRunner implements CellRunner {

  private final RunnerPool pool;
  private final Thread thread;
  private final RunnerQueue queue = new RunnerQueue();
  private final CallbackQueue callbacks;
  private final TimerHub timers;
  private final BlockingRunner blocking;
  private final ActorClock clock;
  private final IdleStrategy idle = new BackoffIdleStrategy(100, 100, 1, 1_000_000L);
  private volatile boolean stopping;

  public StealingRunner(
      final RunnerPool pool,
      final String name,
      final ThreadFactory threadFactory,
      final BlockingRunner blocking,
      final ActorClock sharedClock,
      final SchedulerMetrics metrics) {
    this.pool = pool;
    this.callbacks = new CallbackQueue(this::hint);
    this.timers = new TimerHub(this, metrics);
    this.blocking = blocking;
    this.clock = sharedClock != null ? sharedClock : new DefaultActorClock();
    this.thread = threadFactory.newThread(this::runBody);
    this.thread.setName(name);
  }

  public void start() {
    thread.start();
  }

  public RunnerQueue getQueue() {
    return queue;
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
          cell = steal();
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
          execute(context, cell);
          idle.reset();
        } else {
          idle.idle();
        }
      }
    } finally {
      CarrierContext.unbind();
    }
  }

  private ActorCell steal() {
    final RunnerPool victims = pool;
    final int size = victims.runnerCount();
    if (size <= 1) {
      return null;
    }
    int start = ThreadLocalRandom.current().nextInt(size);
    for (int i = 0; i < size; i++) {
      final StealingRunner victim = victims.runnerAt((start + i) % size);
      if (victim != this && !victim.queue.isEmpty()) {
        final ActorCell cell = victim.queue.poll();
        if (cell != null) {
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
