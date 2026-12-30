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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.actor.runtime.core.ActorCell;
import com.anyilanxin.orcheng.actor.runtime.core.SchedulerMetrics;
import com.anyilanxin.orcheng.actor.runtime.core.TimerHub;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@DisplayName("actor-runtime 第二轮审查回归测试")
class ActorAuditRound2Test {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  private void startScheduler(final SimpleMeterRegistry registry) {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("round2")
            .setMeterRegistry(registry)
            .build();
    scheduler.start();
  }

  @Test
  @Timeout(15)
  @DisplayName("VirtualCarrier 启动即在 onActorStarting 调用 schedule 不应因 thread==null 失败")
  void virtualCarrierScheduleInStartingNeverFails() throws Exception {
    startScheduler(null);
    final int count = 200;
    final var done = new CountDownLatch(count);
    final List<Throwable> errors = new CopyOnWriteArrayList<>();

    for (int i = 0; i < count; i++) {
      final var actor =
          new Actor() {
            @Override
            protected void onActorStarting() {
              actor.schedule(Duration.ofMillis(1), done::countDown);
            }

            @Override
            protected void onActorFailed() {
              errors.add(new AssertionError("Virtual actor failed during startup"));
              done.countDown();
            }
          };
      scheduler.submitActor(actor, SchedulingHints.VIRTUAL_THREAD);
    }

    assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
    assertThat(errors).isEmpty();
  }

  @Test
  @Timeout(20)
  @DisplayName("并发 closeAsync 与 failNow 不应抛二次完成异常或挂死")
  void concurrentCloseAsyncAndFailNowNeverDoubleCompletesOrHangs() throws Exception {
    startScheduler(null);
    for (int round = 0; round < 100; round++) {
      final var actor = Actor.newActor().name("race-" + round).build();
      scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

      final var start = new CountDownLatch(1);
      final var errors = new CopyOnWriteArrayList<Throwable>();
      final var closeRef = new ActorFuture<?>[1];

      final var t1 =
          new Thread(
              () -> {
                try {
                  start.await();
                  closeRef[0] = actor.closeAsync();
                } catch (final Throwable t) {
                  errors.add(t);
                }
              });
      final var t2 =
          new Thread(
              () -> {
                try {
                  start.await();
                  actor.onActorFailed(new RuntimeException("boom"));
                } catch (final Throwable t) {
                  errors.add(t);
                }
              });

      t1.start();
      t2.start();
      start.countDown();
      t1.join(5000);
      t2.join(5000);

      assertThat(errors).isEmpty();
      try {
        closeRef[0].get(5, TimeUnit.SECONDS);
      } catch (final Exception expectedWhenFailedWon) {
        // failNow 赢得完成权时以异常完成属正常契约
      }
    }
  }

  @Test
  @Timeout(10)
  @DisplayName("TimerHub 周期定时器遇到墙钟回拨不应退化为 1ms 触发风暴")
  void recurringTimerHandlesClockBackwardWithoutStorm() {
    final var hub = new TimerHub(null, SchedulerMetrics.noop());
    final var cell = new ActorCell(Actor.newActor().name("clock-back").build());
    final var fired = new AtomicInteger();

    hub.schedule(cell, 1000L, () -> {}, true, 100L);
    hub.pollExpired(1000L, c -> fired.incrementAndGet());
    assertThat(fired.get()).isEqualTo(1);

    // 模拟 NTP 回拨 500ms（nowMillis=500 < wheel.currentTime=1000）：下一次重排基准应为 1000+100=1100，而非 600
    hub.pollExpired(500L, c -> fired.incrementAndGet());
    assertThat(fired.get()).isEqualTo(1);

    // 回拨未超过下一周期（1050 < 1100），不应触发
    hub.pollExpired(1050L, c -> fired.incrementAndGet());
    assertThat(fired.get()).isEqualTo(1);

    // 到达 1100ms 正常触发一次
    hub.pollExpired(1100L, c -> fired.incrementAndGet());
    assertThat(fired.get()).isEqualTo(2);
  }

  @Test
  @Timeout(10)
  @DisplayName("TimerSlot.abort 与 TimerHandle.cancel 共用原子状态，取消指标只计一次")
  void timerAbortAndCancelCountOnlyOnce() throws Exception {
    final var registry = new SimpleMeterRegistry();
    startScheduler(registry);
    final var actor = Actor.newActor().name("cancel-once").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var handleFuture = new CompletableActorFuture<ScheduledTimer>();
    actor.run(() -> handleFuture.complete(actor.schedule(Duration.ofSeconds(60), () -> {})));
    final var handle = handleFuture.get(5, TimeUnit.SECONDS);

    actor.closeAsync().get(5, TimeUnit.SECONDS);
    // 终态清理已 abort，再重复 cancel 不得二次计数
    handle.cancel();
    handle.cancel();

    assertThat(registry.counter("scheduler.timer.cancelled", "scheduler", "round2").count())
        .isEqualTo(1.0);
  }

  @Test
  @Timeout(10)
  @DisplayName("onFirstCompletion 不应对后续失败的 future 调用 closer")
  void onFirstCompletionSkipsCloserForFailedFutures() throws Exception {
    startScheduler(null);
    final var actor = Actor.newActor().name("first-comp").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var f1 = CompletableActorFuture.completed("winner");
    final var f2 = CompletableActorFuture.<String>completedExceptionally(new RuntimeException("e"));
    final var closerCalls = new AtomicInteger();
    final var done = new CountDownLatch(1);

    actor.run(
        () -> {
          actor
              .getControl()
              .runOnFirstCompletion(
                  List.of(f1, f2),
                  (v, e) -> {},
                  v -> closerCalls.incrementAndGet());
          actor.schedule(Duration.ofMillis(20), done::countDown);
        });

    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(closerCalls.get()).isZero();
  }

  @Test
  @Timeout(10)
  @DisplayName("CompletableActorFuture.onComplete 已完成与竞态完成均严格执行一次")
  void onCompleteInvokedExactlyOnce() throws Exception {
    final var completed = CompletableActorFuture.completed("ok");
    final var alreadyCount = new AtomicInteger();
    completed.onComplete((v, e) -> alreadyCount.incrementAndGet(), Runnable::run);
    assertThat(alreadyCount.get()).isEqualTo(1);

    for (int round = 0; round < 50; round++) {
      final var future = new CompletableActorFuture<String>();
      final var count = new AtomicInteger();
      final var start = new CountDownLatch(1);
      final var t1 =
          new Thread(
              () -> {
                try {
                  start.await();
                  future.onComplete((v, e) -> count.incrementAndGet(), Runnable::run);
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              });
      final var t2 =
          new Thread(
              () -> {
                try {
                  start.await();
                  future.complete("ok");
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              });
      t1.start();
      t2.start();
      start.countDown();
      t1.join(5000);
      t2.join(5000);
      assertThat(count.get()).isEqualTo(1);
    }
  }

  @Test
  @Timeout(15)
  @DisplayName("R2-P1-03a: startingFuture 仅在 onActorStarted 执行完毕后才完成，且 onActorStarted 抛异常会失败 startingFuture")
  void startingFutureCompletesStrictlyAfterOnActorStarted() throws Exception {
    startScheduler(null);
    for (int round = 0; round < 30; round++) {
      final var startedFinished = new AtomicBoolean(false);
      final var actor =
          new Actor() {
            @Override
            protected void onActorStarted() {
              try {
                Thread.sleep(2);
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              startedFinished.set(true);
            }
          };

      scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);
      assertThat(startedFinished.get()).isTrue();
      actor.closeAsync().get(5, TimeUnit.SECONDS);
    }

    final var failingActor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            throw new IllegalStateException("onActorStarted failed");
          }
        };
    final var starting = scheduler.submitActor(failingActor);
    assertThatThrownBy(() -> starting.get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasCauseInstanceOf(IllegalStateException.class);
    failingActor.closeAsync().get(5, TimeUnit.SECONDS);
  }

  @Test
  @Timeout(15)
  @DisplayName("R2-P1-03b: onActorStarting 期间提交 20 个 fastLane 任务后，外部 submitted 任务不得抢跑在 onActorStarted 之前")
  void startingFastLaneBurstDoesNotAllowExternalSubmittedToPreemptOnActorStarted()
      throws Exception {
    startScheduler(null);
    for (int round = 0; round < 50; round++) {
      final List<String> events = new CopyOnWriteArrayList<>();
      final var startingEntered = new CountDownLatch(1);
      final var externalQueued = new CountDownLatch(1);
      final var allDone = new CountDownLatch(1);

      final var actor =
          new Actor() {
            @Override
            protected void onActorStarting() {
              startingEntered.countDown();
              try {
                externalQueued.await(5, TimeUnit.SECONDS);
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              // 连续提交 20 个 fastLane 任务（超过 ENVELOPE_FAIR_STREAK=16）
              for (int i = 0; i < 20; i++) {
                actor.run(() -> {});
              }
            }

            @Override
            protected void onActorStarted() {
              events.add("onActorStarted");
            }
          };

      final var starting = scheduler.submitActor(actor);
      assertThat(startingEntered.await(5, TimeUnit.SECONDS)).isTrue();
      actor
          .getControl()
          .runVoid(
              () -> {
                events.add("external");
                allDone.countDown();
              });
      externalQueued.countDown();

      starting.get(5, TimeUnit.SECONDS);
      assertThat(allDone.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(events).containsExactly("onActorStarted", "external");
      actor.closeAsync().get(5, TimeUnit.SECONDS);
    }
  }
}
