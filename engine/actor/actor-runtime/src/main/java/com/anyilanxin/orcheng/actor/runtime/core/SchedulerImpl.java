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

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.SchedulingHints;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.concurrent.ThreadFactory;

/**
 * 调度器实现：三组载体（CPU/IO/虚拟）+ 阻塞外包池聚合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class SchedulerImpl {

  private final String schedulerName;
  private final RunnerPool cpuPool;
  private final RunnerPool ioPool;
  private final VirtualPool virtualPool;
  private final BlockingRunner blockingRunner;
  private final ThreadFactory threadFactory;
  private final SchedulerMetrics metrics;
  private volatile Duration blockingShutdownTime = Duration.ofSeconds(300);
  private volatile boolean stopped;

  public SchedulerImpl(
      final String schedulerName,
      final int cpuThreads,
      final int ioThreads,
      final ThreadFactory threadFactory,
      final ActorClock sharedClock,
      final io.micrometer.core.instrument.MeterRegistry meterRegistry) {
    this.schedulerName = schedulerName;
    this.threadFactory = threadFactory;
    this.metrics = new SchedulerMetrics(meterRegistry, schedulerName);
    this.blockingRunner = new BlockingRunner(schedulerName, metrics);
    this.cpuPool =
        new RunnerPool(
            cpuThreads,
            schedulerName + "-cpu-runner",
            threadFactory,
            blockingRunner,
            sharedClock,
            metrics);
    this.ioPool =
        new RunnerPool(
            ioThreads,
            schedulerName + "-io-runner",
            threadFactory,
            blockingRunner,
            sharedClock,
            metrics);
    this.virtualPool = new VirtualPool(blockingRunner, sharedClock, metrics);
  }

  public void start() {
    cpuPool.start();
    ioPool.start();
  }

  public ActorFuture<Void> submitActor(final Actor actor, final SchedulingHints hints) {
    if (stopped) {
      return CompletableActorFuture.completedExceptionally(
          new IllegalStateException("ActorScheduler '" + schedulerName + "' 已停止"));
    }
    final ActorControl control = actor.getControl();
    final ActorCell cell = control.getCell();
    metrics.incActorSubmitted();
    switch (hints) {
      case IO_BOUND -> {
        requireRunners(ioPool, "-io-runner");
        if (!cell.onScheduled(ioPool, metrics)) {
          return closedOrExistingStartingFuture(cell);
        }
        // 必须经调度门 CAS（WAITING→WAKING_UP）后再入队: 首次调度若绕过 CAS 直接入队,
        // gate 停留 WAITING, 后续提交者在 runner 取走-接管窗口内 CAS 成功会再次入队同一 cell
        cell.wakeSignal();
      }
      case VIRTUAL_THREAD -> {
        return virtualPool.submitTask(cell);
      }
      default -> {
        requireRunners(cpuPool, "-cpu-runner");
        if (!cell.onScheduled(cpuPool, metrics)) {
          return closedOrExistingStartingFuture(cell);
        }
        cell.wakeSignal();
      }
    }
    return cell.getStartingFuture();
  }

  private static ActorFuture<Void> closedOrExistingStartingFuture(final ActorCell cell) {
    final ActorFuture<Void> existing = cell.getStartingFuture();
    return existing != null
        ? existing
        : CompletableActorFuture.completedExceptionally(new IllegalStateException("Actor 已关闭"));
  }

  /**
   * 池内没有 runner 线程时路由无处可投（{@code RunnerPool.route} 会数组越界，cell 卡在 WAKING_UP）：在提交处给出明确的配置错误。 线程数配成 0
   * 的池可以存在（如网关不设 IO 池），只是不能承接对应类型的 actor。
   */
  private void requireRunners(final RunnerPool pool, final String poolSuffix) {
    if (pool.runnerCount() == 0) {
      throw new IllegalStateException(
          "Actor pool '"
              + schedulerName
              + poolSuffix
              + "' has no runner threads; raise its thread count above 0 to schedule actors on it");
    }
  }

  public void stop() {
    stopped = true;
    cpuPool.stop();
    ioPool.stop();
    virtualPool.stop();
    blockingRunner.shutdown(blockingShutdownTime);
    metrics.close();
  }

  public void setBlockingTasksShutdownTime(final Duration shutdownTime) {
    this.blockingShutdownTime = shutdownTime;
  }

  public String getSchedulerName() {
    return schedulerName;
  }

  /** Atomix 集成用: 与旧语义一致返回调度器名本身 */
  public String actorSchedulerName() {
    return schedulerName;
  }

  /** 默认线程工厂（使用 {@link CarrierThread} 直挂载体上下文，线程名由各 runner 自行设置） */
  public static ThreadFactory defaultThreadFactory() {
    return r -> {
      final Thread thread = new CarrierThread(r);
      thread.setDaemon(false);
      return thread;
    };
  }
}
