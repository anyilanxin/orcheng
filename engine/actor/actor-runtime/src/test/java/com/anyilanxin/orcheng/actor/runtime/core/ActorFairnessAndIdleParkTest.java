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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorCondition;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import com.anyilanxin.orcheng.actor.runtime.clock.ControlledActorClock;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * 覆盖 Phase 1–4 核心契约的回归测试：
 *
 * <ol>
 *   <li>submitted 外部洪泛下不饿死 readySubscriptions（Condition / Future / Timer）
 *   <li>drain() 4ms 时间片让位保护同池其他 actor 尾延迟
 *   <li>StealingRunner 动态 park 降低空闲唤醒，且忙碌溢出唤醒空闲 runner 立即窃取
 *   <li>ControlledActorClock 立即唤醒 parked runner；自定义 ActorClock 定时器 1ms 封顶不丢失
 *   <li>四态单原子字 SchedulingGate 单元测试与 4→1 高并发突发零丢唤醒
 * </ol>
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@DisplayName("actor-runtime 公平性、空闲 park 与四态调度门回归")
class ActorFairnessAndIdleParkTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
      scheduler = null;
    }
  }

  @Test
  @Timeout(30)
  @DisplayName("P0: 外部 submitted 持续洪泛时，Condition 与 Future 订阅必须在有界步数内被消费")
  void submittedFloodDoesNotStarveReadySubscriptions() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("sub-fairness")
            .build();
    scheduler.start();

    final AtomicReference<ActorCondition> conditionRef = new AtomicReference<>();
    final CompletableActorFuture<String> future = new CompletableActorFuture<>();
    final AtomicInteger envelopesBeforeCondition = new AtomicInteger(-1);
    final AtomicInteger envelopesBeforeFuture = new AtomicInteger(-1);
    final AtomicInteger envelopeCounter = new AtomicInteger();
    final CountDownLatch subscriptionsFired = new CountDownLatch(2);
    final CountDownLatch gateHold = new CountDownLatch(1);
    final CountDownLatch actorInGate = new CountDownLatch(1);

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            conditionRef.set(
                actor.onCondition(
                    "flood-cond",
                    () -> {
                      envelopesBeforeCondition.set(envelopeCounter.get());
                      subscriptionsFired.countDown();
                    }));
            actor.runOnCompletion(
                future,
                (v, e) -> {
                  envelopesBeforeFuture.set(envelopeCounter.get());
                  subscriptionsFired.countDown();
                });
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);

    // 先卡住单线程 runner，把 1000 条 submitted + 两条就绪订阅全部堆齐在队列里，确保 drain 从满队起跑
    actor
        .getControl()
        .runBehind(
            () -> {
              actorInGate.countDown();
              try {
                gateHold.await(10, TimeUnit.SECONDS);
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            });
    assertThat(actorInGate.await(5, TimeUnit.SECONDS)).isTrue();

    final int floodTotal = 1000;
    final CountDownLatch floodDone = new CountDownLatch(floodTotal);
    for (int i = 0; i < floodTotal; i++) {
      actor
          .getControl()
          .runBehind(
              () -> {
                envelopeCounter.incrementAndGet();
                floodDone.countDown();
              });
    }
    conditionRef.get().signal();
    future.complete("ok");
    gateHold.countDown();

    assertThat(subscriptionsFired.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(floodDone.await(10, TimeUnit.SECONDS)).isTrue();

    // 每连续消费 16 条信封强制消费 1 条就绪订阅：两条订阅必须在很前面就被消费，绝不能等到 1000 条之后
    assertThat(envelopesBeforeCondition.get()).isBetween(0, 64);
    assertThat(envelopesBeforeFuture.get()).isBetween(0, 64);
    actor.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("P1: drain() 4ms 时间片上限在 256 条预算之前主动让位给同池另一 actor")
  void drainDeadlineYieldsToPeerActorBeforeBudget() throws Exception {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("deadline-yield")
            .setMeterRegistry(registry)
            .build();
    scheduler.start();

    final AtomicInteger heavyCompletedWhenPeerRan = new AtomicInteger(-1);
    final AtomicInteger heavyDoneCount = new AtomicInteger();
    final CountDownLatch peerRan = new CountDownLatch(1);
    final CountDownLatch heavyStarted = new CountDownLatch(1);

    final Actor heavy = new Actor() {};
    final Actor peer = new Actor() {};
    scheduler.submitActor(heavy).get(10, TimeUnit.SECONDS);
    scheduler.submitActor(peer).get(10, TimeUnit.SECONDS);

    // 给 heavy 塞 40 条每条 ~2ms 的重任务（总计 ~80ms，远少于 256 条预算，但超过 4ms 时间片）
    final int heavyTasks = 40;
    final CountDownLatch allHeavyDone = new CountDownLatch(heavyTasks);
    for (int i = 0; i < heavyTasks; i++) {
      final int idx = i;
      heavy
          .getControl()
          .runBehind(
              () -> {
                if (idx == 0) {
                  heavyStarted.countDown();
                }
                busyWaitMillis(2);
                heavyDoneCount.incrementAndGet();
                allHeavyDone.countDown();
              });
    }
    assertThat(heavyStarted.await(5, TimeUnit.SECONDS)).isTrue();

    // 在 heavy 第 1 条执行期间提交 peer 任务：若无 4ms 时间片，peer 必须等到 40 条全跑完才执行
    peer.getControl()
        .runBehind(
            () -> {
              heavyCompletedWhenPeerRan.set(heavyDoneCount.get());
              peerRan.countDown();
            });

    assertThat(peerRan.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(allHeavyDone.await(10, TimeUnit.SECONDS)).isTrue();

    assertThat(heavyCompletedWhenPeerRan.get())
        .as("peer 应在 heavy 跑完前通过 4ms 时间片让位抢到执行")
        .isLessThan(heavyTasks);
    assertThat(
            registry
                .find("scheduler.drain.yielded")
                .tag("pool", "cpu")
                .tag("reason", "deadline")
                .counter()
                .count())
        .isGreaterThanOrEqualTo(1.0);

    heavy.close();
    peer.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("P1/Phase2: 空闲 runner 深度 park 不空转，且忙碌溢出立即唤醒空闲 runner 窃取")
  void idleParkReducesWakeupsAndBusyOverflowWakesSiblingToSteal() throws Exception {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    final SchedulerMetrics metrics = new SchedulerMetrics(registry, "idle-steal");
    final BlockingRunner blocking = new BlockingRunner("idle-steal", metrics);
    final RunnerPool pool =
        new RunnerPool(
            2,
            "idle-steal-cpu-runner",
            SchedulerImpl.defaultThreadFactory(),
            blocking,
            null,
            metrics);
    pool.start();
    try {
      // 等待两条 runner 进入 parked 状态
      waitUntil(() -> pool.runnerAt(0).isParked() && pool.runnerAt(1).isParked(), 5_000);
      final long before0 = pool.runnerAt(0).parkCycles();
      final long before1 = pool.runnerAt(1).parkCycles();

      // 空闲等待 200ms：无定时器时应保持深度 park，唤醒次数应为 0（旧版 1ms 轮询约 200 次）
      Thread.sleep(200);
      final long delta0 = pool.runnerAt(0).parkCycles() - before0;
      final long delta1 = pool.runnerAt(1).parkCycles() - before1;
      assertThat(delta0).as("runner-0 空闲 200ms 内不应周期性空转").isLessThanOrEqualTo(2L);
      assertThat(delta1).as("runner-1 空闲 200ms 内不应周期性空转").isLessThanOrEqualTo(2L);

      // 构造两个 actor，强制让它们初始落到同一条 runner（通过重复绑定直到同 homeRunner）
      final Actor actorA = new Actor() {
        @Override
        public String getName() {
          return "actor-a";
        }
      };
      final Actor actorB = new Actor() {
        @Override
        public String getName() {
          return "actor-b";
        }
      };
      final ActorCell cellA = actorA.getControl().getCell();
      final ActorCell cellB = actorB.getControl().getCell();
      assertThat(cellA.onScheduled(pool, metrics)).isTrue();
      cellA.wakeSignal();
      cellA.getStartingFuture().get(5, TimeUnit.SECONDS);

      assertThat(cellB.onScheduled(pool, metrics)).isTrue();
      cellB.wakeSignal();
      cellB.getStartingFuture().get(5, TimeUnit.SECONDS);

      // 把 cellA 和 cellB 的 homeRunner 设为同一条 runner（借助已启动后的 runner 亲和，直接压测忙碌溢出唤醒）
      final StealingRunner runner0 = pool.runnerAt(0);
      final StealingRunner runner1 = pool.runnerAt(1);
      // 先通过直接让两个 cell 都曾在 runner0 上执行来保证同归属：停稳后在 runner0 上锁住 A，再向同 home 提交 B
      waitUntil(() -> runner0.isParked() && runner1.isParked(), 5_000);

      // 找到与 cellB 同 homeRunner 的忙碌阻塞者（若 cellA 与 cellB 不同 home，就新建一个与 cellB 同 home 的阻塞 actor）
      Actor blocker = actorA;
      final CellRunner bHome = cellB.getHomeRunner();
      int attempts = 0;
      while (blocker.getControl().getCell().getHomeRunner() != bHome && attempts++ < 32) {
        final Actor candidate = new Actor() {};
        final ActorCell cCell = candidate.getControl().getCell();
        cCell.onScheduled(pool, metrics);
        cCell.wakeSignal();
        cCell.getStartingFuture().get(5, TimeUnit.SECONDS);
        if (cCell.getHomeRunner() == bHome) {
          blocker = candidate;
        } else {
          candidate.close();
        }
      }
      assertThat(blocker.getControl().getCell().getHomeRunner()).isSameAs(bHome);

      // 等两条 runner 再次全部深度 park
      waitUntil(() -> runner0.isParked() && runner1.isParked(), 5_000);

      final CountDownLatch blockerHolding = new CountDownLatch(1);
      final CountDownLatch releaseBlocker = new CountDownLatch(1);
      final CountDownLatch bRanWhileBlockerHeld = new CountDownLatch(1);
      final AtomicReference<String> bThreadName = new AtomicReference<>();
      final AtomicReference<String> blockerThreadName = new AtomicReference<>();

      blocker
          .getControl()
          .runBehind(
              () -> {
                blockerThreadName.set(Thread.currentThread().getName());
                blockerHolding.countDown();
                try {
                  releaseBlocker.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              });
      assertThat(blockerHolding.await(5, TimeUnit.SECONDS)).isTrue();

      // 此时 bHome 正在执行 blocker（非 parked），另一条 sibling 处于深度 park；
      // 提交给 cellB 会路由到 bHome，必须触发溢出唤醒 sibling 立即窃取并在 blocker 释放前完成！
      final long startNanos = System.nanoTime();
      actorB
          .getControl()
          .runBehind(
              () -> {
                bThreadName.set(Thread.currentThread().getName());
                bRanWhileBlockerHeld.countDown();
              });

      assertThat(bRanWhileBlockerHeld.await(2, TimeUnit.SECONDS))
          .as("空闲 sibling 必须被忙碌溢出唤醒并立即窃取 cellB")
          .isTrue();
      final long stealLatencyMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
      assertThat(stealLatencyMillis).isLessThan(500L);
      assertThat(bThreadName.get()).isNotEqualTo(blockerThreadName.get());
      assertThat(registry.find("scheduler.steal.count").tag("pool", "cpu").counter().count())
          .isGreaterThanOrEqualTo(1.0);

      releaseBlocker.countDown();
      actorA.close();
      actorB.close();
      if (blocker != actorA) {
        blocker.close();
      }
    } finally {
      pool.stop();
      blocking.shutdown(Duration.ofSeconds(5));
      metrics.close();
    }
  }

  @Test
  @Timeout(30)
  @DisplayName("P1/Phase2: ControlledActorClock 推进时间立即唤醒 parked StealingRunner")
  void controlledClockWakesParkedStealingRunnerImmediately() throws Exception {
    final ControlledActorClock clock = new ControlledActorClock();
    clock.pin(Instant.ofEpochMilli(1_000_000L));
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setActorClock(clock)
            .setSchedulerName("ctrl-clock-park")
            .build();
    scheduler.start();

    final CountDownLatch scheduled = new CountDownLatch(1);
    final CountDownLatch fired = new CountDownLatch(1);
    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            // 排一个 10 分钟后的远期定时器，让 runner 深度 park 10 分钟
            actor.schedule(Duration.ofMinutes(10), fired::countDown);
            scheduled.countDown();
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);
    assertThat(scheduled.await(5, TimeUnit.SECONDS)).isTrue();

    // 稍等让 runner 进入深度 park
    Thread.sleep(30);
    assertThat(fired.getCount()).isEqualTo(1);

    // 步进受控时钟 10 分钟：wakeListener 必须立即 unpark runner 触发定时器
    clock.addTime(Duration.ofMinutes(10));
    assertThat(fired.await(2, TimeUnit.SECONDS)).isTrue();
    actor.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("P1/Phase2: 自定义 ActorClock（无 wakeListener）定时器受 1ms park 封顶保护仍正常触发")
  void customActorClockTimerFiresWithOneMillisParkCap() throws Exception {
    final AtomicLong fakeMillis = new AtomicLong(5_000_000L);
    final ActorClock customClock =
        new ActorClock() {
          @Override
          public boolean update() {
            return true;
          }

          @Override
          public long getTimeMillis() {
            return fakeMillis.get();
          }

          @Override
          public long getNanosSinceLastMillisecond() {
            return 0;
          }

          @Override
          public long getNanoTime() {
            return fakeMillis.get() * 1_000_000L;
          }
        };

    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setActorClock(customClock)
            .setSchedulerName("custom-clock-park")
            .build();
    scheduler.start();

    final CountDownLatch scheduled = new CountDownLatch(1);
    final CountDownLatch fired = new CountDownLatch(1);
    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            actor.schedule(Duration.ofHours(1), fired::countDown);
            scheduled.countDown();
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);
    assertThat(scheduled.await(5, TimeUnit.SECONDS)).isTrue();
    Thread.sleep(20);
    assertThat(fired.getCount()).isEqualTo(1);

    // 推进自定义时钟（无 wakeListener），1ms 封顶保证 runner 迅速唤醒触发
    fakeMillis.addAndGet(Duration.ofHours(1).toMillis());
    assertThat(fired.await(2, TimeUnit.SECONDS)).isTrue();
    actor.close();
  }

  @Test
  @DisplayName("P3/Phase4: 四态单原子字 SchedulingGate 状态转换与非法状态快失败")
  void fourStateSchedulingGateTransitions() {
    final SchedulingGate gate = new SchedulingGate();
    assertThat(gate.state()).isEqualTo(SchedulingGate.WAITING);

    // WAITING -> WAKING_UP：首次成功，二次返回 false（零原子写）
    assertThat(gate.signalWakeup()).isTrue();
    assertThat(gate.state()).isEqualTo(SchedulingGate.WAKING_UP);
    assertThat(gate.signalWakeup()).isFalse();

    // WAKING_UP -> RUNNING
    assertThat(gate.markRunning()).isTrue();
    assertThat(gate.state()).isEqualTo(SchedulingGate.RUNNING);
    assertThat(gate.markRunning()).isFalse();

    // RUNNING -> RUNNING_NOTIFIED：首次 CAS 标脏，后续返回 false（零原子写）
    assertThat(gate.signalWakeup()).isFalse();
    assertThat(gate.state()).isEqualTo(SchedulingGate.RUNNING_NOTIFIED);
    assertThat(gate.signalWakeup()).isFalse();
    assertThat(gate.state()).isEqualTo(SchedulingGate.RUNNING_NOTIFIED);

    // RUNNING_NOTIFIED + mustRequeue=false -> 直接转 WAKING_UP（不经过 WAITING），返回 true
    assertThat(gate.trySleepOrRequeue(false)).isTrue();
    assertThat(gate.state()).isEqualTo(SchedulingGate.WAKING_UP);

    // WAKING_UP -> RUNNING -> mustRequeue=true -> 直接转 WAKING_UP
    assertThat(gate.markRunning()).isTrue();
    assertThat(gate.trySleepOrRequeue(true)).isTrue();
    assertThat(gate.state()).isEqualTo(SchedulingGate.WAKING_UP);

    // WAKING_UP -> RUNNING -> mustRequeue=false（无新唤醒）-> WAITING
    assertThat(gate.markRunning()).isTrue();
    assertThat(gate.trySleepOrRequeue(false)).isFalse();
    assertThat(gate.state()).isEqualTo(SchedulingGate.WAITING);

    // 非 RUNNING 态调用 trySleepOrRequeue 必须快失败（不静默兜底）
    assertThatThrownBy(() -> gate.trySleepOrRequeue(true))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  @Timeout(30)
  @DisplayName("P3/Phase4: 4 生产者突发向单 actor 投递 10 万任务，零丢唤醒且最终门归 WAITING")
  void multiProducerBurstZeroLostWakeup() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("burst-4to1")
            .build();
    scheduler.start();

    final int producers = 4;
    final int perProducer = 25_000;
    final int total = producers * perProducer;
    final AtomicInteger executed = new AtomicInteger();
    final CountDownLatch allDone = new CountDownLatch(total);
    final AtomicBoolean concurrentViolation = new AtomicBoolean();
    final AtomicBoolean inActor = new AtomicBoolean();

    final Actor actor = new Actor() {};
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);

    final ExecutorService pool = Executors.newFixedThreadPool(producers);
    final CountDownLatch startGun = new CountDownLatch(1);
    try {
      for (int p = 0; p < producers; p++) {
        pool.submit(
            () -> {
              try {
                startGun.await();
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
              }
              for (int i = 0; i < perProducer; i++) {
                actor
                    .getControl()
                    .runVoid(
                        () -> {
                          if (!inActor.compareAndSet(false, true)) {
                            concurrentViolation.set(true);
                          }
                          executed.incrementAndGet();
                          inActor.set(false);
                          allDone.countDown();
                        });
              }
            });
      }
      startGun.countDown();
      assertThat(allDone.await(20, TimeUnit.SECONDS))
          .as("已执行 %d / %d", executed.get(), total)
          .isTrue();
      assertThat(executed.get()).isEqualTo(total);
      assertThat(concurrentViolation.get()).isFalse();

      // 等待 owner 收尾后门应回到 WAITING
      waitUntil(
          () -> actor.getControl().getCell().getGate().state() == SchedulingGate.WAITING, 2_000);
      assertThat(actor.getControl().getCell().getGate().state()).isEqualTo(SchedulingGate.WAITING);
    } finally {
      pool.shutdownNow();
      actor.close();
    }
  }

  private static void busyWaitMillis(final long millis) {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    while (System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
  }

  private static void waitUntil(final java.util.function.BooleanSupplier cond, final long timeoutMs)
      throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (!cond.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
  }
}
