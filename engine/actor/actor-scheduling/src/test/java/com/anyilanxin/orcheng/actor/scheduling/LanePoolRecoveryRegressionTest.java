/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.actor.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.InstantSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

@DisplayName("actor-scheduling 缺陷回归测试")
class LanePoolRecoveryRegressionTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  @Test
  @Timeout(15)
  @DisplayName("LaneActor 失败重建后应触发 onLaneRecovered 回调，且重试期间死亡应回滚在途登记")
  void laneRecoveryCallbackAndRollbackOnFailureDuringRetry() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("lane-reg")
            .build();
    scheduler.start();

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var writer = mock(EventLogWriter.class);
    when(writer.canAppend(any(), anyInt(), anyInt())).thenReturn(true);
    when(writer.tryAppend(any(), anyList()))
        .thenReturn(new AppendResult.Rejected(AppendResult.RejectionReason.REQUEST_WINDOW_EXHAUSTED));

    final CommandEnvelopeFactory<TestDomain.LifeCycle> factory =
        (lifeCycle, opRef) -> new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[8]));

    final var schedulerFactory =
        new TimerSchedulerFactory<>(
            () -> ExecutionPhase.RUNNING,
            () -> false,
            () -> writer,
            registry,
            factory,
            InstantSource.system(),
            Duration.ofMillis(50),
            TimerMetrics.noop(),
            LoggerFactory.getLogger(LanePoolRecoveryRegressionTest.class));

    final var pool = new LanePool<>(scheduler, schedulerFactory, 0);
    final var laneFailed = new CountDownLatch(1);
    final var laneRecovered = new CountDownLatch(1);
    pool.setFailureListener(
        new LaneFailureListener() {
          @Override
          public void onLaneFailed(final ExecutionLane lane) {
            laneFailed.countDown();
          }

          @Override
          public void onLaneRecovered(final ExecutionLane lane) {
            laneRecovered.countDown();
          }
        });

    final var driver = Actor.newActor().name("driver").build();
    scheduler.submitActor(driver).get(5, TimeUnit.SECONDS);

    final var launchFuture = new com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture<>();
    driver.run(() -> pool.launch(driver.getControl()).onComplete((v, e) -> launchFuture.complete(null)));
    launchFuture.get(5, TimeUnit.SECONDS);

    // 投递一个会进入退避重试的定时任务
    final var appendAttempted = new CountDownLatch(1);
    when(writer.tryAppend(any(), anyList()))
        .thenAnswer(
            inv -> {
              appendAttempted.countDown();
              return new AppendResult.Rejected(
                  AppendResult.RejectionReason.REQUEST_WINDOW_EXHAUSTED);
            });

    final var computeLane = pool.actorFor(ExecutionLane.COMPUTE);
    final var payload =
        new DirectBufferWriter().wrap(new UnsafeBuffer("cmd".getBytes(StandardCharsets.UTF_8)));
    computeLane
        .scheduler()
        .scheduleAfter(
            Duration.ZERO,
            collector -> {
              collector.appendCommand(42L, TestDomain.LifeCycle.TRIGGER, payload, -1L);
              return collector.build();
            });

    assertThat(appendAttempted.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(registry.contains(TestDomain.LifeCycle.TRIGGER, 42L)).isTrue();

    // 在重试退避期间令车道 actor 失败
    computeLane.onActorFailed(new RuntimeException("lane crash"));

    assertThat(laneFailed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(laneRecovered.await(5, TimeUnit.SECONDS)).isTrue();
    // 死亡前退避中的批次 key 必须被回滚释放，不能永久卡死在 registry 中
    assertThat(registry.contains(TestDomain.LifeCycle.TRIGGER, 42L)).isFalse();
  }
}
