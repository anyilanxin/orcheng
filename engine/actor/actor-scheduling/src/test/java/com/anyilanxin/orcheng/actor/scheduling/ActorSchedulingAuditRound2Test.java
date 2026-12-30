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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.actor.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedKeySet;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import java.time.Duration;
import java.time.InstantSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.agrona.collections.LongHashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

@DisplayName("actor-scheduling 第二轮审查回归测试")
class ActorSchedulingAuditRound2Test {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  @Test
  @Timeout(10)
  @DisplayName("OrderedTimerScheduler 先 cancel 后 admit 不应导致 queued 指标负漂移")
  void cancelBeforeAdmitDoesNotDriftMetricsNegative() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("sched-r2")
            .build();
    scheduler.start();

    final var enqueued = new AtomicInteger();
    final var dequeued = new AtomicInteger();
    final var metrics =
        new TimerMetrics() {
          @Override
          public void onEnqueue() {
            enqueued.incrementAndGet();
          }

          @Override
          public void onDequeue() {
            dequeued.incrementAndGet();
          }

          @Override
          public void observeLag(final long lagMillis) {}

          @Override
          public void observeRunTime(final long runTimeMillis) {}
        };

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var timerScheduler =
        new TimerSchedulerFactory<>(
                () -> ExecutionPhase.RUNNING,
                () -> false,
                () -> mock(EventLogWriter.class),
                registry,
                TestDomain.ENVELOPE_FACTORY,
                InstantSource.system(),
                Duration.ofMillis(200),
                metrics,
                LoggerFactory.getLogger(ActorSchedulingAuditRound2Test.class))
            .create();

    final var actor = Actor.newActor().name("cancel-drift").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var done = new CountDownLatch(1);
    actor.run(
        () -> {
          timerScheduler.attach(actor.getControl());
          final var handle = timerScheduler.scheduleAfter(Duration.ofSeconds(10), () -> {});
          handle.cancel();
          actor.schedule(Duration.ofMillis(20), done::countDown);
        });

    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(dequeued.get()).isLessThanOrEqualTo(enqueued.get());
    timerScheduler.close();
  }

  @Test
  @DisplayName("BoundedKeySet 重复 add 不误淘汰；addAll 超容仍严格受限于 capacity")
  void boundedKeySetRespectsCapacityAndExistingKeys() {
    final var set = new BoundedKeySet(3);
    set.add(1L);
    set.add(2L);
    set.add(3L);
    // 已存在 key 不应触发淘汰
    set.add(2L);
    assertThat(set.size()).isEqualTo(3);
    assertThat(set.contains(1L)).isTrue();
    assertThat(set.contains(2L)).isTrue();
    assertThat(set.contains(3L)).isTrue();

    // 批量超容插入应截断至 capacity
    final var incoming = new LongHashSet();
    for (long i = 10; i < 20; i++) {
      incoming.add(i);
    }
    set.addAll(incoming);
    assertThat(set.size()).isEqualTo(3);
  }

  @Test
  @DisplayName("StagedRegistry 未 commit 时 rollback 不应移除主集合已有 key")
  void uncommittedRollbackDoesNotRemoveCommittedKeys() {
    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    registry.add(TestDomain.LifeCycle.TRIGGER, 99L);

    final var staged = registry.stage();
    staged.add(TestDomain.LifeCycle.TRIGGER, 99L);
    staged.rollback();

    assertThat(registry.contains(TestDomain.LifeCycle.TRIGGER, 99L)).isTrue();
  }

  @Test
  @Timeout(10)
  @DisplayName("LanePool 连续启动失败超过上限后应停止重建避免风暴")
  void lanePoolStopsRebuildingAfterMaxConsecutiveFailures() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("lane-cap")
            .build();
    scheduler.start();

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var factory =
        new TimerSchedulerFactory<>(
            () -> ExecutionPhase.RUNNING,
            () -> false,
            () -> {
              throw new IllegalStateException("permanent init failure");
            },
            registry,
            TestDomain.ENVELOPE_FACTORY,
            InstantSource.system(),
            Duration.ofMillis(50),
            TimerMetrics.noop(),
            LoggerFactory.getLogger(ActorSchedulingAuditRound2Test.class));

    final var pool =
        new LanePool<>(
            scheduler,
            factory,
            0,
            Duration.ofMillis(10),
            Duration.ofMillis(20),
            Duration.ofSeconds(30));
    final var failures = new AtomicInteger();
    pool.setFailureListener(
        new LaneFailureListener() {
          @Override
          public void onLaneFailed(final ExecutionLane lane) {
            failures.incrementAndGet();
          }

          @Override
          public void onLaneRecovered(final ExecutionLane lane) {}
        });

    final var driver = Actor.newActor().name("driver").build();
    scheduler.submitActor(driver).get(5, TimeUnit.SECONDS);
    final var launched = new CompletableActorFuture<Void>();
    driver.run(
        () ->
            pool.launch(driver.getControl())
                .onComplete((v, e) -> launched.complete(null), Runnable::run));
    launched.get(5, TimeUnit.SECONDS);

    Thread.sleep(300L);
    // 初次失败 1 + 最大连续重建 5 = 6 次失败后彻底停手
    assertThat(failures.get()).isEqualTo(6);
  }

  @Test
  @DisplayName("BatchCapacityExceededException 关闭堆栈采集")
  void batchCapacityExceededHasNoStackTrace() {
    final var ex = new BatchCapacityExceededException(100, 10, 500);
    assertThat(ex.getStackTrace()).isEmpty();
  }

  @Test
  @Timeout(10)
  @DisplayName("OrderedTimerScheduler 跨线程 close 应串行到属主 actor 执行且不触发 PriorityQueue NPE 或指标漂移")
  void crossThreadCloseSerializesOntoOwnerWithoutRaceOrMetricDrift() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(0)
            .setSchedulerName("sched-close-race")
            .build();
    scheduler.start();

    final var enqueued = new AtomicInteger();
    final var dequeued = new AtomicInteger();
    final var metrics =
        new TimerMetrics() {
          @Override
          public void onEnqueue() {
            enqueued.incrementAndGet();
          }

          @Override
          public void onDequeue() {
            dequeued.incrementAndGet();
          }

          @Override
          public void observeLag(final long lagMillis) {}

          @Override
          public void observeRunTime(final long runTimeMillis) {}
        };

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var timerScheduler =
        new TimerSchedulerFactory<>(
                () -> ExecutionPhase.RUNNING,
                () -> false,
                () -> mock(EventLogWriter.class),
                registry,
                TestDomain.ENVELOPE_FACTORY,
                InstantSource.system(),
                Duration.ofMillis(200),
                metrics,
                LoggerFactory.getLogger(ActorSchedulingAuditRound2Test.class))
            .create();

    final var actor = Actor.newActor().name("close-race").build();
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);
    final var attached = new CountDownLatch(1);
    actor.run(
        () -> {
          timerScheduler.attach(actor.getControl());
          attached.countDown();
        });
    assertThat(attached.await(5, TimeUnit.SECONDS)).isTrue();

    // 在测试线程连续并发提交大量 scheduleAfter/cancel 后立即跨线程 close()
    final int count = 20_000;
    for (int i = 0; i < count; i++) {
      final var handle = timerScheduler.scheduleAfter(Duration.ofSeconds(60), () -> {});
      if ((i & 1) == 0) {
        handle.cancel();
      }
    }
    timerScheduler.close();

    // 等 actor 完全排空后校验：所有入队条目均已出队，零 NPE、零指标泄漏
    final var drained = new CountDownLatch(1);
    actor.run(drained::countDown);
    assertThat(drained.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(dequeued.get()).isEqualTo(enqueued.get());
  }

  @Test
  @Timeout(10)
  @DisplayName("R2-P1-02: 调用方 actor 已进入 CLOSING 阶段时，LanePool.shutdown(cc) 仍能正常完成不挂起")
  void lanePoolShutdownCompletesWhenCallerControlIsClosing() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("lane-shutdown-closing")
            .build();
    scheduler.start();

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var factory =
        new TimerSchedulerFactory<>(
            () -> ExecutionPhase.RUNNING,
            () -> false,
            () -> mock(EventLogWriter.class),
            registry,
            TestDomain.ENVELOPE_FACTORY,
            InstantSource.system(),
            Duration.ofMillis(50),
            TimerMetrics.noop(),
            LoggerFactory.getLogger(ActorSchedulingAuditRound2Test.class));

    final var pool = new LanePool<>(scheduler, factory, 0);
    final var shutdownCompleted = new CompletableActorFuture<Void>();

    final var hostActor =
        new Actor() {
          @Override
          protected void onActorClosing() {
            // 此时 hostActor 的 ConcurrencyControl 处于 CLOSING 相位，cc.execute() 会拒绝外部任务；
            // LanePool.shutdown(cc) 必须仍能完成聚合 future 而不挂死
            actor.runOnCompletion(
                pool.shutdown(actor),
                (v, err) -> {
                  if (err != null) {
                    shutdownCompleted.completeExceptionally(err);
                  } else {
                    shutdownCompleted.complete(null);
                  }
                });
          }
        };

    scheduler.submitActor(hostActor).get(5, TimeUnit.SECONDS);
    final var launched = new CompletableActorFuture<Void>();
    hostActor.run(
        () ->
            pool.launch(hostActor.getControl())
                .onComplete(
                    (v, e) -> {
                      if (e != null) {
                        launched.completeExceptionally(e);
                      } else {
                        launched.complete(null);
                      }
                    },
                    Runnable::run));
    launched.get(5, TimeUnit.SECONDS);

    hostActor.closeAsync().get(5, TimeUnit.SECONDS);
    shutdownCompleted.get(5, TimeUnit.SECONDS);
  }
}
