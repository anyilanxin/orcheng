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

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * 审查修复回归测试：R1（REPEAT 信封重复回池）、R2（onScheduled 发布顺序）、R3（handleFailure / drain 逃逸异常）、 P1（drain 内/相位推进时自唤醒）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@DisplayName("actor-runtime 审查修复回归测试")
class ActorReviewFixesRegressionTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  @Test
  @Timeout(30)
  @DisplayName("R1: runUntilDone 结束后信封不重复回池，后续连续自提交均正常执行且完成 future")
  void repeatEnvelopeNotDoubleReleased() throws Exception {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("r1-repeat")
            .setMeterRegistry(registry)
            .build();
    scheduler.start();

    final AtomicInteger rounds = new AtomicInteger();
    final AtomicInteger first = new AtomicInteger();
    final AtomicInteger second = new AtomicInteger();
    final List<ActorFuture<Void>> futures = new CopyOnWriteArrayList<>();
    final CountDownLatch repeatDone = new CountDownLatch(1);

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarted() {
            actor.runUntilDone(
                () -> {
                  if (rounds.incrementAndGet() < 3) {
                    actor.yieldThread();
                  } else {
                    repeatDone.countDown();
                  }
                });
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);
    assertThat(repeatDone.await(5, TimeUnit.SECONDS)).isTrue();

    actor
        .call(
            () -> {
              futures.add(actor.getControl().run(first::incrementAndGet));
              futures.add(actor.getControl().run(second::incrementAndGet));
              return null;
            })
        .get(5, TimeUnit.SECONDS);

    for (final ActorFuture<Void> f : futures) {
      f.get(5, TimeUnit.SECONDS);
    }
    assertThat(first.get()).isEqualTo(1);
    assertThat(second.get()).isEqualTo(1);

    actor.close();
    // 1 次 REPEAT（仅完成时计 1 次）+ 1 次 call + 2 次 run = 4 次 job 执行
    assertThat(registry.find("scheduler.job.executed").tag("pool", "cpu").counter().count())
        .isEqualTo(4.0);
  }

  @Test
  @Timeout(30)
  @DisplayName("R2: 并发早期提交不得抢在 onActorStarting 之前执行")
  void concurrentEarlySubmitNeverRunsBeforeOnActorStarting() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(4)
            .setSchedulerName("r2-publish")
            .build();
    scheduler.start();

    final AtomicInteger jobBeforeStarting = new AtomicInteger();
    final AtomicInteger startedBeforeStarting = new AtomicInteger();

    for (int i = 0; i < 1_000; i++) {
      final boolean[] startingRan = {false};
      final Actor actor =
          new Actor() {
            @Override
            protected void onActorStarting() {
              startingRan[0] = true;
            }

            @Override
            protected void onActorStarted() {
              if (!startingRan[0]) {
                startedBeforeStarting.incrementAndGet();
              }
            }
          };
      final CountDownLatch go = new CountDownLatch(1);
      final Thread submitter =
          new Thread(
              () -> {
                try {
                  go.await();
                } catch (final InterruptedException e) {
                  return;
                }
                for (int k = 0; k < 20; k++) {
                  actor
                      .getControl()
                      .runVoid(
                          () -> {
                            if (!startingRan[0]) {
                              jobBeforeStarting.incrementAndGet();
                            }
                          });
                }
              });
      submitter.start();
      go.countDown();
      scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);
      submitter.join();
      actor.close();
    }

    assertThat(jobBeforeStarting.get()).isZero();
    assertThat(startedBeforeStarting.get()).isZero();
  }

  @Test
  @Timeout(30)
  @DisplayName("R3: 已完成 future 回调抛 Error 时不中断 transitionFailed，onActorFailed 与 closeFuture 正常触发")
  void escapedErrorInAdvancePhaseTransitionsFailedCleanly() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("r3-advance-error")
            .build();
    scheduler.start();

    final CountDownLatch failedHook = new CountDownLatch(1);
    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            actor
                .getCell()
                .getStartingFuture()
                .onComplete(
                    (v, e) -> {
                      if (e == null) {
                        throw new AssertionError("boom in advancePhase callback");
                      }
                    },
                    Runnable::run);
          }

          @Override
          protected void onActorFailed() {
            failedHook.countDown();
          }
        };
    scheduler.submitActor(actor);

    assertThat(failedHook.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(actor.isActorClosed()).isTrue();
  }

  @Test
  @Timeout(30)
  @DisplayName("R3: handleFailure 抛异常后 actor 仍可正常处理后续任务")
  void handleFailureThrowingKeepsActorAlive() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("r3-handle-failure-alive")
            .build();
    scheduler.start();

    final Actor actor =
        new Actor() {
          @Override
          protected void handleFailure(final Throwable failure) {
            throw new IllegalStateException("hook boom", failure);
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);

    final ActorFuture<Void> failedJob =
        actor.run(
            () -> {
              throw new RuntimeException("job boom");
            });
    final CountDownLatch failedObserved = new CountDownLatch(1);
    failedJob.onComplete(
        (v, e) -> {
          if (e != null) {
            failedObserved.countDown();
          }
        },
        Runnable::run);
    assertThat(failedObserved.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(actor.call(() -> "still-alive").get(5, TimeUnit.SECONDS)).isEqualTo("still-alive");
    actor.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("P1: drain 内已完成 future 的 runOnCompletion 与相位推进期间的 condition signal 均不丢唤醒")
  void selfWakeInDrainAndAdvancePhaseNeverLost() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("p1-self-wake")
            .build();
    scheduler.start();

    final CountDownLatch completedCb = new CountDownLatch(1);
    final CountDownLatch condFired = new CountDownLatch(1);
    final AtomicBoolean conditionRegistered = new AtomicBoolean();
    final ActorCondition[] condRef = new ActorCondition[1];

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            actor.runOnCompletion(
                CompletableActorFuture.completed("now"), (v, e) -> completedCb.countDown());
            condRef[0] = actor.onCondition("after-start", condFired::countDown);
            conditionRegistered.set(true);
            actor
                .getCell()
                .getStartingFuture()
                .onComplete(
                    (v, e) -> {
                      if (e == null && conditionRegistered.get()) {
                        condRef[0].signal();
                      }
                    },
                    Runnable::run);
          }
        };
    scheduler.submitActor(actor).get(10, TimeUnit.SECONDS);

    assertThat(completedCb.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(condFired.await(5, TimeUnit.SECONDS)).isTrue();
    actor.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("R4: STARTING 期间外部持续涌入 submitted 触发预算让位时，fastLane 排空后仍应推进至 STARTED")
  void startingAdvancesUnderContinuousExternalSubmittedFlood() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("r4-starting-flood")
            .build();
    scheduler.start();

    final AtomicBoolean flood = new AtomicBoolean(true);
    final CountDownLatch startingEntered = new CountDownLatch(1);
    final CountDownLatch allowStartingExit = new CountDownLatch(1);
    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            startingEntered.countDown();
            try {
              allowStartingExit.await(5, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };

    final Thread flooder =
        new Thread(
            () -> {
              while (flood.get()) {
                actor.getControl().runVoid(() -> {});
              }
            });
    final ActorFuture<Void> starting = scheduler.submitActor(actor);
    assertThat(startingEntered.await(5, TimeUnit.SECONDS)).isTrue();
    // 预塞超过 DRAIN_BUDGET 的外部任务后再启动持续洪泛，确保 STARTING 必经预算让位分支
    for (int i = 0; i < 400; i++) {
      actor.getControl().runVoid(() -> {});
    }
    flooder.start();
    allowStartingExit.countDown();
    try {
      starting.get(5, TimeUnit.SECONDS);
    } finally {
      flood.set(false);
      flooder.join(5000);
    }
    actor.close();
  }

  @Test
  @Timeout(30)
  @DisplayName("P2: 条件与定时器从 owner/外部线程取消后应 O(1) 摘除且订阅计数归零")
  void cancelledSubscriptionsUnlinkedCleanly() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setSchedulerName("p2-unlink")
            .build();
    scheduler.start();

    final Actor actor = new Actor() {};
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final List<ActorCondition> externalConds = new CopyOnWriteArrayList<>();
    final List<ScheduledTimer> externalTimers = new CopyOnWriteArrayList<>();
    actor
        .call(
            () -> {
              for (int i = 0; i < 100; i++) {
                final ActorCondition c = actor.getControl().onCondition("owner-" + i, () -> {});
                c.cancel();
                final ScheduledTimer t =
                    actor.getControl().schedule(java.time.Duration.ofHours(1), () -> {});
                t.cancel();
              }
              for (int i = 0; i < 100; i++) {
                externalConds.add(actor.getControl().onCondition("ext-" + i, () -> {}));
                externalTimers.add(
                    actor.getControl().schedule(java.time.Duration.ofHours(1), () -> {}));
              }
              return null;
            })
        .get(5, TimeUnit.SECONDS);

    for (final ActorCondition c : externalConds) {
      c.cancel();
    }
    for (final ScheduledTimer t : externalTimers) {
      t.cancel();
    }
    // 等待外部线程投递到 readySubscriptions 的取消通知排空完成 O(1) 摘除
    // （drain 常规优先级 submitted 先于 readySubscriptions，高负载抢占下单次 call 可能先于 readySubscriptions 执行）
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    int remaining = -1;
    while (System.nanoTime() < deadline) {
      remaining =
          actor
              .call(
                  () -> {
                    final var field =
                        com.anyilanxin.orcheng.actor.runtime.core.ActorCell.class.getDeclaredField(
                            "subscriptionCount");
                    field.setAccessible(true);
                    return field.getInt(actor.getControl().getCell());
                  })
              .get(5, TimeUnit.SECONDS);
      if (remaining == 0) {
        break;
      }
      Thread.sleep(5);
    }
    assertThat(remaining).isZero();
    actor.close();
  }
}
