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

import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import io.micrometer.core.instrument.Counter;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 平台线程池（CPU/IO 各一实例）：固定 runner + home 亲和 / P2C 初始选槽 + 忙碌溢出唤醒空闲窃取。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RunnerPool implements CellPool {

  private final StealingRunner[] runners;
  private final String name;
  private final String poolShortName;
  private final SchedulerMetrics metrics;
  private final AtomicInteger parkedCount = new AtomicInteger();

  public RunnerPool(
      final int threadCount,
      final String namePrefix,
      final ThreadFactory threadFactory,
      final BlockingRunner blocking,
      final ActorClock sharedClock,
      final SchedulerMetrics metrics) {
    this.name = namePrefix;
    this.poolShortName = derivePoolName(namePrefix);
    this.metrics = metrics;
    final Counter stealCounter = metrics.stealCounter(poolShortName);
    this.runners = new StealingRunner[threadCount];
    for (int i = 0; i < threadCount; i++) {
      runners[i] =
          new StealingRunner(
              this,
              namePrefix + "-" + i,
              threadFactory,
              blocking,
              sharedClock,
              metrics,
              stealCounter);
    }
    metrics.registerQueueDepthGauge(
        poolShortName,
        () -> {
          long total = 0;
          for (final StealingRunner runner : runners) {
            total += runner.getQueue().size();
          }
          return total;
        });
  }

  /** "{scheduler}-cpu-runner" → "cpu" */
  private static String derivePoolName(final String namePrefix) {
    final String stripped =
        namePrefix.endsWith("-runner")
            ? namePrefix.substring(0, namePrefix.length() - "-runner".length())
            : namePrefix;
    final int dash = stripped.lastIndexOf('-');
    return dash > 0 ? stripped.substring(dash + 1) : stripped;
  }

  @Override
  public String poolName() {
    return poolShortName;
  }

  public void start() {
    for (final StealingRunner runner : runners) {
      runner.start();
    }
  }

  public void stop() {
    for (final StealingRunner runner : runners) {
      runner.signalStop();
    }
    for (final StealingRunner runner : runners) {
      runner.join();
    }
  }

  /**
   * 唤醒路由：优先 home runner（缓存局部性），首次调度用 P2C 择优。
   *
   * <p>若目标 runner 已处于 parked 状态，直接唤醒目标即可；若目标 runner 正在忙碌或自旋，则在存在空闲 parked runner 时顺带唤醒至多 1 条空闲
   * runner 起来窃取（防惊群、保障深度 park 下的零延迟窃取）。
   */
  public void route(final ActorCell cell) {
    final CellRunner home = cell.getHomeRunner();
    final StealingRunner target =
        home instanceof final StealingRunner homeRunner ? homeRunner : selectRunnerP2C();
    target.getQueue().offer(cell);
    if (!target.unparkIfParked()) {
      target.hint();
      if (runners.length > 1 && parkedCount.get() > 0) {
        wakeOneParked(target);
      }
    }
  }

  /** Power-of-Two-Choices 初始路由：优先挑空闲 parked runner，同态下选队列更浅者。 */
  private StealingRunner selectRunnerP2C() {
    final int count = runners.length;
    if (count == 1) {
      return runners[0];
    }
    final ThreadLocalRandom rng = ThreadLocalRandom.current();
    final int first = rng.nextInt(count);
    final int second = count == 2 ? (1 - first) : (first + 1 + rng.nextInt(count - 1)) % count;
    final StealingRunner a = runners[first];
    final StealingRunner b = runners[second];
    final boolean aParked = a.isParked();
    final boolean bParked = b.isParked();
    if (aParked != bParked) {
      return aParked ? a : b;
    }
    return a.getQueue().size() <= b.getQueue().size() ? a : b;
  }

  /** 唤醒至多 1 条除 exclude 之外的 parked runner 协助窃取。 */
  private void wakeOneParked(final StealingRunner exclude) {
    final int count = runners.length;
    final int start = ThreadLocalRandom.current().nextInt(count);
    for (int i = 0; i < count; i++) {
      final StealingRunner candidate = runners[(start + i) % count];
      if (candidate != exclude && candidate.unparkIfParked()) {
        return;
      }
    }
  }

  void onRunnerParked() {
    parkedCount.incrementAndGet();
  }

  void onRunnerUnparked() {
    parkedCount.decrementAndGet();
  }

  /** 供 runner park 前复查：检查同池其他 runner 队列中是否已有可窃取任务。 */
  boolean hasAnyStealableWork(final StealingRunner self) {
    for (final StealingRunner runner : runners) {
      if (runner != self && !runner.getQueue().isEmpty()) {
        return true;
      }
    }
    return false;
  }

  public int runnerCount() {
    return runners.length;
  }

  public StealingRunner runnerAt(final int index) {
    return runners[index];
  }
}
