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
package com.anyilanxin.orcheng.actor.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.anyilanxin.orcheng.actor.runtime.clock.ControlledActorClock;
import com.anyilanxin.orcheng.actor.runtime.core.ActorCell;
import com.anyilanxin.orcheng.actor.runtime.core.ConditionSlot;
import com.anyilanxin.orcheng.actor.runtime.core.Phases;
import com.anyilanxin.orcheng.actor.runtime.core.TimerSlot;
import com.anyilanxin.orcheng.actor.runtime.core.VirtualPool;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.runtime.startup.StartupProcess;
import com.anyilanxin.orcheng.actor.runtime.startup.StartupStep;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@DisplayName("actor-runtime 加固回归测试")
class ActorHardeningRegressionTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
      scheduler = null;
    }
  }

  private ActorScheduler startScheduler(final int cpuThreads, final ControlledActorClock clock) {
    final var builder =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(cpuThreads)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("hardening")
            .setMeterRegistry(new SimpleMeterRegistry());
    if (clock != null) {
      builder.setActorClock(clock);
    }
    scheduler = builder.build();
    scheduler.start();
    return scheduler;
  }

  @Test
  @Timeout(5)
  @DisplayName("P0-A1: DRAIN_BUDGET 让位且仅剩到期订阅时仍会重新唤醒执行")
  void drainBudgetYieldWithOnlyDueSubscriptionDoesNotLoseWakeup() throws Exception {
    startScheduler(1, null);
    final CountDownLatch conditionRan = new CountDownLatch(1);
    final CountDownLatch readyToBurst = new CountDownLatch(1);
    final AtomicReference<ActorCondition> condRef = new AtomicReference<>();

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            condRef.set(actor.onCondition("cond", conditionRan::countDown));
            readyToBurst.countDown();
          }
        };
    scheduler.submitActor(actor).join(5, TimeUnit.SECONDS);
    assertThat(readyToBurst.await(5, TimeUnit.SECONDS)).isTrue();

    final ActorCondition cond = condRef.get();
    // 一次性塞入 256 个任务 + 触发条件订阅（模拟先记票再排空恰好满预算）
    actor.getControl().run(
        () -> {
          cond.signal();
          for (int i = 0; i < 256; i++) {
            actor.getControl().runVoid(() -> {});
          }
        });
    assertThat(conditionRan.await(5, TimeUnit.SECONDS)).isTrue();
    actor.closeAsync().join(5, TimeUnit.SECONDS);
  }

  @Test
  @Timeout(5)
  @DisplayName("P0-A2: 同线程 Actor B 调用 Actor A 的 fail/close 不得跳过 A 的调度门")
  void crossActorFailFromSameRunnerDoesNotBypassGate() throws Exception {
    startScheduler(1, null);
    final CountDownLatch failedOnA = new CountDownLatch(1);
    final AtomicReference<ActorControl> failedThreadControl = new AtomicReference<>();

    final Actor actorA =
        new Actor() {
          @Override
          protected void onActorFailed() {
            failedThreadControl.set(ActorControl.current());
            failedOnA.countDown();
          }
        };
    final Actor actorB =
        new Actor() {
          void triggerFailOn(final Actor target) {
            actor.run(() -> target.getControl().fail(new RuntimeException("boom")));
          }
        };
    scheduler.submitActor(actorA).join(5, TimeUnit.SECONDS);
    scheduler.submitActor(actorB).join(5, TimeUnit.SECONDS);

    // 同一单线程 runner 上：B 内调用 A.fail() 必须投递给 A 自己执行，不得在 B 的执行上下文直闯
    ((Actor) actorB).getControl().run(() -> actorA.getControl().fail(new RuntimeException("boom")))
        .join(5, TimeUnit.SECONDS);

    assertThat(failedOnA.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(failedThreadControl.get()).isSameAs(actorA.getControl());
    actorB.closeAsync().join(5, TimeUnit.SECONDS);
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A1: VirtualPool.stop() 后再 route() 不泄漏新的虚拟线程")
  void virtualPoolRouteAfterStopDoesNotLeakThread() throws Exception {
    final var metrics =
        com.anyilanxin.orcheng.actor.runtime.core.SchedulerMetrics.noop();
    final var blocking =
        new com.anyilanxin.orcheng.actor.runtime.core.BlockingRunner("vp-test", metrics);
    final VirtualPool pool =
        new VirtualPool(blocking, new ControlledActorClock(), metrics);
    pool.stop();

    final ActorCell dummy = new ActorCell(new Actor() {});
    pool.route(dummy);

    final Field carriersField = VirtualPool.class.getDeclaredField("carriers");
    carriersField.setAccessible(true);
    assertThat((java.util.Map<?, ?>) carriersField.get(pool)).isEmpty();
    blocking.shutdown(Duration.ofSeconds(1));
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A2: 订阅回调调 fail() 正常返回不越界，onActorClosed() 抛异常不翻转成 FAILED")
  void subscriptionFailAndCloseHookExceptionPreserveTerminalState() throws Exception {
    startScheduler(2, null);
    final AtomicInteger failCalls = new AtomicInteger();
    final CountDownLatch failedLatch = new CountDownLatch(1);
    final Actor failingSubActor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            final var cond = actor.onCondition("c", () -> actor.fail(new RuntimeException("sub fail")));
            cond.signal();
          }

          @Override
          protected void onActorFailed() {
            failCalls.incrementAndGet();
            failedLatch.countDown();
          }
        };
    scheduler.submitActor(failingSubActor).join(5, TimeUnit.SECONDS);
    assertThat(failedLatch.await(5, TimeUnit.SECONDS)).isTrue();
    Thread.sleep(50);
    assertThat(failCalls.get()).isEqualTo(1);
    assertThat(failingSubActor.getControl().getLifecyclePhase()).isEqualTo(Phases.FAILED);

    final AtomicInteger closeFailedHook = new AtomicInteger();
    final Actor throwingCloseActor =
        new Actor() {
          @Override
          protected void onActorClosed() {
            throw new RuntimeException("close boom");
          }

          @Override
          protected void onActorFailed() {
            closeFailedHook.incrementAndGet();
          }
        };
    scheduler.submitActor(throwingCloseActor).join(5, TimeUnit.SECONDS);
    throwingCloseActor.closeAsync().join(5, TimeUnit.SECONDS);
    assertThat(throwingCloseActor.getControl().getLifecyclePhase()).isEqualTo(Phases.CLOSED);
    assertThat(closeFailedHook.get()).isZero();
  }

  @Test
  @DisplayName("P1-A3: ConditionSlot 使用 64 位计数与 != 判定，跨越 Integer.MAX_VALUE 后仍正常触发")
  void conditionSlotDoesNotOverflowAtIntMax() throws Exception {
    final ConditionSlot slot = new ConditionSlot(() -> {});
    final Field signalField = ConditionSlot.class.getDeclaredField("signalCount");
    signalField.setAccessible(true);
    final Field runField = ConditionSlot.class.getDeclaredField("runCount");
    runField.setAccessible(true);
    final AtomicLong signalCount = (AtomicLong) signalField.get(slot);
    signalCount.set(Integer.MAX_VALUE);
    runField.setLong(slot, Integer.MAX_VALUE);

    slot.signal();
    assertThat(slot.peekDue()).isTrue();
    assertThat(slot.pollDue()).isTrue();
    assertThat(slot.pollDue()).isFalse();
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A4: ControlledActorClock 推进时间对多 Runner 与虚拟 Actor 均可见")
  void controlledClockWakesMultipleRunnersAndVirtualActors() throws Exception {
    final ControlledActorClock clock = new ControlledActorClock();
    clock.pin(Instant.ofEpochMilli(1000L));
    startScheduler(3, clock);

    final CountDownLatch scheduled = new CountDownLatch(4);
    final CountDownLatch fired = new CountDownLatch(4);
    final List<Actor> actors = new CopyOnWriteArrayList<>();
    for (int i = 0; i < 4; i++) {
      final Actor a =
          new Actor() {
            @Override
            protected void onActorStarted() {
              actor.schedule(Duration.ofSeconds(5), fired::countDown);
              scheduled.countDown();
            }
          };
      actors.add(a);
      scheduler.submitActor(a).join(5, TimeUnit.SECONDS);
    }
    assertThat(scheduled.await(5, TimeUnit.SECONDS)).isTrue();
    clock.addTime(Duration.ofSeconds(6));
    assertThat(fired.await(5, TimeUnit.SECONDS)).isTrue();
    for (final Actor a : actors) {
      a.closeAsync().join(5, TimeUnit.SECONDS);
    }
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A5 / P2-A6: CompletableActorFuture 回调锁外执行无死锁，且 null cause 被归一化")
  void completableFutureDrainsCallbacksOutsideLockAndNormalizesNullCause() throws Exception {
    final CompletableActorFuture<Void> f1 = new CompletableActorFuture<>();
    final CompletableActorFuture<Void> f2 = new CompletableActorFuture<>();
    final CountDownLatch f1Done = new CountDownLatch(1);
    final CountDownLatch f2Done = new CountDownLatch(1);
    final AtomicReference<Throwable> capturedCause = new AtomicReference<>();

    f1.onComplete((v, e) -> {
      f2.onComplete((v2, e2) -> f2Done.countDown(), Runnable::run);
      f1Done.countDown();
    }, Runnable::run);
    f2.onComplete((v, e) -> {
      capturedCause.set(e);
      f1.onComplete((v1, e1) -> {}, Runnable::run);
    }, Runnable::run);

    final Thread t1 = new Thread(() -> f1.complete(null));
    final Thread t2 = new Thread(() -> f2.completeExceptionally("failed without cause", null));
    t1.start();
    t2.start();
    t1.join(3000);
    t2.join(3000);
    assertThat(f1Done.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(f2Done.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(capturedCause.get()).isNotNull().hasMessage("failed without cause");
  }

  @Test
  @Timeout(5)
  @DisplayName("P2-A2: StartupProcess 并发 shutdown 不重复执行步骤 shutdown，且透传更新后的 context")
  void startupProcessDeduplicatesShutdownAndPropagatesContext() throws Exception {
    startScheduler(1, null);
    final AtomicInteger step1Shutdowns = new AtomicInteger();
    final AtomicReference<String> seenByStep0 = new AtomicReference<>();
    final CompletableActorFuture<String> step1Gate = new CompletableActorFuture<>();

    final StartupStep<String> step0 =
        new StartupStep<>() {
          @Override
          public String getName() {
            return "s0";
          }

          @Override
          public ActorFuture<String> startup(final String ctx) {
            return CompletableActorFuture.completed(ctx);
          }

          @Override
          public ActorFuture<String> shutdown(final String ctx) {
            seenByStep0.set(ctx);
            return CompletableActorFuture.completed(ctx);
          }
        };
    final StartupStep<String> step1 =
        new StartupStep<>() {
          @Override
          public String getName() {
            return "s1";
          }

          @Override
          public ActorFuture<String> startup(final String ctx) {
            return step1Gate;
          }

          @Override
          public ActorFuture<String> shutdown(final String ctx) {
            step1Shutdowns.incrementAndGet();
            return CompletableActorFuture.completed("updated-ctx");
          }
        };

    final StartupProcess<String> process = new StartupProcess<>(List.of(step0, step1));
    final Actor host = new Actor() {};
    scheduler.submitActor(host).join(5, TimeUnit.SECONDS);

    final CompletableActorFuture<Void> done = new CompletableActorFuture<>();
    host.getControl().run(
        () -> {
          final var startFuture = process.startup(host.getControl(), "init");
          process.shutdown(host.getControl(), "init");
          step1Gate.complete("init");
          startFuture.onComplete((v, e) -> done.complete(null), Runnable::run);
        });
    done.join(5, TimeUnit.SECONDS);
    assertThat(step1Shutdowns.get()).isEqualTo(1);
    assertThat(seenByStep0.get()).isEqualTo("updated-ctx");
    host.closeAsync().join(5, TimeUnit.SECONDS);
  }

  @Test
  @DisplayName("P2-A7: TimerWheel 在负时间戳下不抛越界异常")
  void timerWheelHandlesNegativeTimestamps() throws Exception {
    final Class<?> wheelClass =
        Class.forName("com.anyilanxin.orcheng.actor.runtime.core.TimerWheel");
    final var ctor = wheelClass.getDeclaredConstructor();
    ctor.setAccessible(true);
    final Object wheel = ctor.newInstance();
    final TimerSlot slot = new TimerSlot(() -> {});
    slot.setDeadlineMillis(-10L, 1L);
    final var offer = wheelClass.getDeclaredMethod("offer", TimerSlot.class);
    offer.setAccessible(true);
    final var drain =
        wheelClass.getDeclaredMethod("drainExpired", long.class, java.util.function.Consumer.class);
    drain.setAccessible(true);
    assertThatCode(
            () -> {
              offer.invoke(wheel, slot);
              drain.invoke(wheel, -5L, (java.util.function.Consumer<TimerSlot>) s -> {});
            })
        .doesNotThrowAnyException();
  }
}
