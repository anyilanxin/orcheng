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
  // 独立缓存行填充，隔离 parkedCount 读写与轮询游标/对象头之间的伪共享
  private final PaddedAtomicInteger parkedCount = new PaddedAtomicInteger();
  private final PaddedAtomicInteger nextInitialRunner = new PaddedAtomicInteger();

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
   * 唤醒路由：优先 home runner（缓存局部性），首次调度用轮询起手的 P2C 均匀散列并避开忙碌槽位。
   *
   * <p>唤醒纪律：
   *
   * <ul>
   *   <li>同线程自重排（{@code finishDrain → routeSelf}）：本线程即将回到 {@code runBody} 消费本队，仅在入队前本队已有其他积压
   *       cell（真正溢出）时唤醒至多 1 条空闲兄弟窃取，单 actor 自重排绝不惊动空闲线程；
   *   <li>跨线程投递：目标深度 parked 时直接唤醒目标；目标处于微秒短休眠时补 {@code hint()}；仅在目标正忙于执行其他 cell 或队列已积压时，顺带唤醒至多 1
   *       条空闲兄弟起来窃取（防惊群、保缓存亲和与零延迟溢出窃取）。
   * </ul>
   */
  public void route(final ActorCell cell) {
    final CellRunner home = cell.getHomeRunner();
    final StealingRunner target =
        home instanceof final StealingRunner homeRunner ? homeRunner : selectRunnerInitial();
    if (target.isOnOwnerThread()) {
      // 同线程自重排快路径：本队为空时直存 owner 独占 localNext，省去 ConcurrentLinkedQueue 节点与 LongAdder
      if (target.tryOfferLocal(cell)) {
        return;
      }
      final boolean hadQueued = !target.getQueue().isEmpty();
      target.getQueue().offer(cell);
      if (hadQueued && runners.length > 1 && parkedCount.get() > 0) {
        wakeOneParked(target);
      }
      return;
    }
    final boolean hadQueued = !target.getQueue().isEmpty();
    target.getQueue().offer(cell);
    // Dekker 协议保证：ring.offer() 内的 CAS(tail) 与 parkUntilNextEvent() 内的
    // PARKED.setVolatile(true)+fullFence
    // 全序配对；目标活跃/自旋时 parked=false，跳过冗余 LockSupport.unpark（免 C++ Parker 锁风暴）
    if (target.unparkIfParked()) {
      return;
    }
    if (runners.length > 1 && (hadQueued || target.isExecuting()) && parkedCount.get() > 0) {
      wakeOneParked(target);
    }
  }

  /** 轮询起手的 Power-of-Two-Choices 初始路由：低负载下保证 N 个常驻 actor 严格均匀散列到 N 条 runner，高负载下优先队列更浅或空闲槽位。 */
  private StealingRunner selectRunnerInitial() {
    final int count = runners.length;
    if (count == 1) {
      return runners[0];
    }
    final int first = Math.floorMod(nextInitialRunner.getAndIncrement(), count);
    final int second =
        count == 2
            ? (1 - first)
            : (first + 1 + ThreadLocalRandom.current().nextInt(count - 1)) % count;
    final StealingRunner a = runners[first];
    final StealingRunner b = runners[second];
    final long aSize = a.getQueue().size();
    final long bSize = b.getQueue().size();
    if (aSize != bSize) {
      return aSize < bSize ? a : b;
    }
    final boolean aBusy = a.isExecuting();
    final boolean bBusy = b.isExecuting();
    if (aBusy != bBusy) {
      return aBusy ? b : a;
    }
    return a;
  }

  /** 64B 填充计数器，避免多 runner 进出 park 时的缓存行伪共享。 */
  private static final class PaddedAtomicInteger extends AtomicInteger {
    @SuppressWarnings("unused")
    private long p0, p1, p2, p3, p4, p5, p6, p7;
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

  /** 供 runner 深度 park 前复查：检查同池所有兄弟队列（含非执行态），保证 100% 工作守恒与零丢唤醒。 */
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
