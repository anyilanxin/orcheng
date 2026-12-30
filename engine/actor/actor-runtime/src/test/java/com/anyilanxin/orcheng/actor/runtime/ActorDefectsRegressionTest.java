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

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.runtime.retry.AbortableRetryStrategy;
import com.anyilanxin.orcheng.actor.runtime.startup.StartupProcess;
import com.anyilanxin.orcheng.actor.runtime.startup.StartupStep;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@DisplayName("actor-runtime 缺陷回归测试")
class ActorDefectsRegressionTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  private ActorScheduler startScheduler(final SimpleMeterRegistry registry) {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("regression")
            .setMeterRegistry(registry)
            .build();
    scheduler.start();
    return scheduler;
  }

  @Test
  @Timeout(10)
  @DisplayName("FAILED 相位之后调用 closeAsync 应立即完成而非挂起 400s")
  void closeAsyncAfterFailedCompletesImmediately() throws Exception {
    startScheduler(null);
    final var actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            throw new RuntimeException("boom");
          }
        };

    final var starting = scheduler.submitActor(actor);
    assertThatThrownBy(() -> starting.get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class);
    actor.closeAsync().get(5, TimeUnit.SECONDS);
    assertThat(actor.isActorClosed()).isTrue();
  }

  @Test
  @Timeout(15)
  @DisplayName("STARTING 超过 256 个自提交任务时不应提前推进到 STARTED")
  void drainBudgetYieldInStartingDoesNotAdvancePhasePrematurely() throws Exception {
    startScheduler(null);
    final var startedAfterAllInit = new AtomicInteger();
    final var startedLatch = new CountDownLatch(1);
    final int initTasks = 300;
    final var completedInit = new AtomicInteger();
    final var actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            for (int i = 0; i < initTasks; i++) {
              actor.run(completedInit::incrementAndGet);
            }
          }

          @Override
          protected void onActorStarted() {
            startedAfterAllInit.set(completedInit.get());
            startedLatch.countDown();
          }
        };

    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);
    assertThat(startedLatch.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(startedAfterAllInit.get()).isEqualTo(initTasks);
  }

  @Test
  @Timeout(10)
  @DisplayName("STARTING 期间收到 close 请求仍应先触发 onActorStarted 再触发 onActorCloseRequested")
  void closeRequestedDuringStartingPreservesOnActorStarted() throws Exception {
    startScheduler(null);
    final List<String> events = new CopyOnWriteArrayList<>();
    final var startingEntered = new CountDownLatch(1);
    final var proceedStarting = new CountDownLatch(1);
    final var actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            startingEntered.countDown();
            try {
              proceedStarting.await(5, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            events.add("starting");
          }

          @Override
          protected void onActorStarted() {
            events.add("started");
          }

          @Override
          protected void onActorCloseRequested() {
            events.add("closeRequested");
          }
        };

    scheduler.submitActor(actor);
    assertThat(startingEntered.await(5, TimeUnit.SECONDS)).isTrue();
    final var closing = actor.closeAsync();
    proceedStarting.countDown();
    closing.get(5, TimeUnit.SECONDS);

    assertThat(events).containsExactly("starting", "started", "closeRequested");
  }

  @Test
  @Timeout(10)
  @DisplayName("onActorStarting 内调用 actor.fail 只触发一次 onActorFailed")
  void failNowInStartingDoesNotDoubleTriggerOnActorFailed() throws Exception {
    final var registry = new SimpleMeterRegistry();
    startScheduler(registry);
    final var failedCount = new AtomicInteger();
    final var failedLatch = new CountDownLatch(1);
    final var actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            actor.fail(new RuntimeException("init failed"));
          }

          @Override
          protected void onActorFailed() {
            failedCount.incrementAndGet();
            failedLatch.countDown();
          }
        };

    final var starting = scheduler.submitActor(actor);
    assertThatThrownBy(() -> starting.get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class);
    assertThat(failedLatch.await(5, TimeUnit.SECONDS)).isTrue();
    actor.closeAsync().get(5, TimeUnit.SECONDS);

    assertThat(failedCount.get()).isEqualTo(1);
    assertThat(registry.counter("scheduler.actor.failed", "scheduler", "regression").count())
        .isEqualTo(1.0);
  }

  @Test
  @Timeout(10)
  @DisplayName("VIRTUAL_THREAD actor 的 scheduler.actor.submitted 不应双倍计数")
  void virtualThreadActorSubmittedCountedOnce() throws Exception {
    final var registry = new SimpleMeterRegistry();
    startScheduler(registry);
    final var actor = Actor.newActor().name("vt-metric").build();

    scheduler.submitActor(actor, SchedulingHints.VIRTUAL_THREAD).get(5, TimeUnit.SECONDS);
    actor.closeAsync().get(5, TimeUnit.SECONDS);

    assertThat(registry.counter("scheduler.actor.submitted", "scheduler", "regression").count())
        .isEqualTo(1.0);
  }

  @Test
  @Timeout(10)
  @DisplayName("AbortableRetryStrategy 在退避期间 actor 关闭时 future 应立即异常完成")
  void abortableRetryCompletesWhenActorClosedDuringBackoff() throws Exception {
    startScheduler(null);
    final var firstAttempt = new CountDownLatch(1);
    final var actor = Actor.newActor().name("retry-actor").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var retryFuture =
        new AbortableRetryStrategy(actor)
            .runWithRetry(
                () -> {
                  firstAttempt.countDown();
                  return false;
                });

    assertThat(firstAttempt.await(5, TimeUnit.SECONDS)).isTrue();
    actor.closeAsync().get(5, TimeUnit.SECONDS);

    assertThatThrownBy(() -> retryFuture.get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class);
  }

  @Test
  @Timeout(10)
  @DisplayName("StartupProcess 最后一步完成时并发 shutdown 不应抛出越界异常")
  void startupProcessShutdownOnLastStepDoesNotThrowIndexOutOfBounds() throws Exception {
    startScheduler(null);
    final var actor = Actor.newActor().name("startup-actor").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var step1Done = new CompletableActorFuture<String>();
    final var step2Entered = new CountDownLatch(1);
    final var step2Future = new CompletableActorFuture<String>();
    final List<StartupStep<String>> steps =
        List.of(
            new StartupStep<>() {
              @Override
              public String getName() {
                return "s1";
              }

              @Override
              public ActorFuture<String> startup(final String ctx) {
                step1Done.complete(ctx);
                return step1Done;
              }

              @Override
              public ActorFuture<String> shutdown(final String ctx) {
                return CompletableActorFuture.completed(ctx);
              }
            },
            new StartupStep<>() {
              @Override
              public String getName() {
                return "s2";
              }

              @Override
              public ActorFuture<String> startup(final String ctx) {
                step2Entered.countDown();
                return step2Future;
              }

              @Override
              public ActorFuture<String> shutdown(final String ctx) {
                return CompletableActorFuture.completed(ctx);
              }
            });

    final var process = new StartupProcess<>(steps);
    final var startupFuture = new CompletableActorFuture<ActorFuture<String>>();
    actor.run(() -> startupFuture.complete(process.startup(actor.getControl(), "ok")));
    final var running = startupFuture.get(5, TimeUnit.SECONDS);

    assertThat(step2Entered.await(5, TimeUnit.SECONDS)).isTrue();
    final var shutdownFuture = new CompletableActorFuture<ActorFuture<Void>>();
    actor.run(() -> shutdownFuture.complete(process.shutdown(actor.getControl(), "ok")));
    shutdownFuture.get(5, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
    actor.run(() -> step2Future.complete("ok"));

    assertThatThrownBy(() -> running.get(5, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class);
  }

  @Test
  @Timeout(10)
  @DisplayName("CompletableActorFuture 并发首次 get(timeout) 不应抛出 NPE")
  void concurrentFirstGetDoesNotThrowNpe() throws Exception {
    for (int round = 0; round < 50; round++) {
      final var future = new CompletableActorFuture<String>();
      final var ready = new CountDownLatch(4);
      final List<Throwable> errors = new ArrayList<>();
      final List<Thread> threads = new ArrayList<>();
      for (int t = 0; t < 4; t++) {
        final var thread =
            new Thread(
                () -> {
                  ready.countDown();
                  try {
                    ready.await();
                    assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo("ok");
                  } catch (final Throwable e) {
                    synchronized (errors) {
                      errors.add(e);
                    }
                  }
                });
        threads.add(thread);
        thread.start();
      }
      ready.await();
      future.complete("ok");
      for (final var thread : threads) {
        thread.join(5000);
      }
      assertThat(errors).isEmpty();
    }
  }
}
