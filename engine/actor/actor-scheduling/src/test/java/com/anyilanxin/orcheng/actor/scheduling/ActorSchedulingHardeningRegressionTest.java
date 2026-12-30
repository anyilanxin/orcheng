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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedKeySet;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import java.time.Duration;
import java.time.InstantSource;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

@DisplayName("actor-scheduling 加固回归测试")
class ActorSchedulingHardeningRegressionTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
      scheduler = null;
    }
  }

  private ActorScheduler startScheduler() {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .setSchedulerName("sched-hardening")
            .build();
    scheduler.start();
    return scheduler;
  }

  private OrderedTimerScheduler<String> newScheduler(
      final AtomicReference<ExecutionPhase> phase, final TimerMetrics metrics) {
    final var writer = Mockito.mock(EventLogWriter.class);
    Mockito.when(writer.tryAppend(Mockito.any(), Mockito.anyList()))
        .thenReturn(new AppendResult.Appended(1, 1));
    final var registry = new BoundedPendingCommandRegistry<String>(Map.of());
    return new OrderedTimerScheduler<>(
        phase::get,
        () -> false,
        () -> writer,
        registry,
        (lc, r) -> null,
        InstantSource.system(),
        Duration.ofMillis(20),
        metrics,
        LoggerFactory.getLogger("test"));
  }

  @Test
  @DisplayName("P2-A4: BoundedKeySet 校验容量>0 且边界容量 15 不触发底层 rehash")
  void boundedKeySetValidatesCapacityAndNeverResizesAtBoundary() throws Exception {
    assertThatThrownBy(() -> new BoundedKeySet(0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new BoundedKeySet(-1)).isInstanceOf(IllegalArgumentException.class);

    final BoundedKeySet set = new BoundedKeySet(15);
    final var keysField = BoundedKeySet.class.getDeclaredField("keys");
    keysField.setAccessible(true);
    final var internal = (org.agrona.collections.LongHashSet) keysField.get(set);
    final int initialCapacity = internal.capacity();
    for (long i = 1; i <= 15; i++) {
      set.add(i);
    }
    assertThat(internal.capacity()).isEqualTo(initialCapacity);
    assertThat(set.size()).isEqualTo(15);
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A6 / P2-A1: LaneActor 关闭与失败时排空队列并归零队列深度指标")
  void laneActorCloseAndFailDrainQueueDepth() throws Exception {
    startScheduler();
    final AtomicInteger depth = new AtomicInteger();
    final TimerMetrics metrics =
        new TimerMetrics() {
          @Override
          public void onEnqueue() {
            depth.incrementAndGet();
          }

          @Override
          public void onDequeue() {
            depth.decrementAndGet();
          }

          @Override
          public void observeLag(final long lagMillis) {}

          @Override
          public void observeRunTime(final long runTimeMillis) {}
        };
    final var phase = new AtomicReference<>(ExecutionPhase.RUNNING);
    final var writer = Mockito.mock(EventLogWriter.class);
    Mockito.when(writer.tryAppend(Mockito.any(), Mockito.anyList()))
        .thenReturn(new AppendResult.Appended(1, 1));
    final var registry = new BoundedPendingCommandRegistry<String>(Map.of());
    final TimerSchedulerFactory<String> factory =
        new TimerSchedulerFactory<>(
            phase::get,
            () -> false,
            () -> writer,
            registry,
            (lc, r) -> null,
            InstantSource.system(),
            Duration.ofMillis(20),
            metrics,
            LoggerFactory.getLogger("test"));
    final ExecutionLane lane = ExecutionLane.COMPUTE;

    final CountDownLatch failed = new CountDownLatch(1);
    final LaneActor<String> laneActor = new LaneActor<>(lane, factory, 1, a -> failed.countDown());
    scheduler.submitActor(laneActor).join(5, TimeUnit.SECONDS);

    laneActor.scheduler().scheduleAfter(Duration.ofSeconds(60), () -> {});
    laneActor.scheduler().scheduleAfter(Duration.ofSeconds(60), () -> {});
    // 等待入队任务执行完成
    final long deadline = System.currentTimeMillis() + 3000;
    while (depth.get() < 2 && System.currentTimeMillis() < deadline) {
      Thread.sleep(5);
    }
    assertThat(depth.get()).isEqualTo(2);

    // 关闭时跨线程 close() 与 onActorClosing() 均应安全归零队列深度
    laneActor.closeAsync().join(5, TimeUnit.SECONDS);
    assertThat(depth.get()).isZero();

    // 失败路径同样应归零
    final LaneActor<String> failingLane = new LaneActor<>(lane, factory, 2, a -> failed.countDown());
    scheduler.submitActor(failingLane).join(5, TimeUnit.SECONDS);
    failingLane.scheduler().scheduleAfter(Duration.ofSeconds(60), () -> {});
    while (depth.get() < 1 && System.currentTimeMillis() < deadline) {
      Thread.sleep(5);
    }
    failingLane.getControl().fail(new RuntimeException("lane crash"));
    assertThat(failed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(depth.get()).isZero();
  }

  @Test
  @Timeout(5)
  @DisplayName("P1-A7 / P2-A5: PeriodicSchedule 取消停止后续触发，非 RUNNING 延后任务可被取消")
  void periodicCancelAndDeferredEntryCancelWork() throws Exception {
    startScheduler();
    final var phase = new AtomicReference<>(ExecutionPhase.PAUSED);
    final var metrics = TimerMetrics.noop();
    final var timerScheduler = newScheduler(phase, metrics);
    final Actor host = new Actor() {};
    scheduler.submitActor(host).join(5, TimeUnit.SECONDS);
    host.getControl().run(() -> timerScheduler.attach(host.getControl())).join(5, TimeUnit.SECONDS);

    final AtomicInteger deferredRuns = new AtomicInteger();
    final TimerScheduler.TimerHandle deferred =
        timerScheduler.scheduleAfter(Duration.ofMillis(10), deferredRuns::incrementAndGet);
    Thread.sleep(60);
    deferred.cancel();
    phase.set(ExecutionPhase.RUNNING);
    Thread.sleep(80);
    assertThat(deferredRuns.get()).isZero();

    final AtomicInteger ticks = new AtomicInteger();
    final TimerScheduler.TimerHandle periodic =
        timerScheduler.scheduleEvery(
            Duration.ofMillis(15),
            collector -> {
              ticks.incrementAndGet();
              return collector.build();
            });
    Thread.sleep(60);
    periodic.cancel();
    final int snapshot = ticks.get();
    Thread.sleep(80);
    assertThat(ticks.get()).isLessThanOrEqualTo(snapshot + 1);

    // 跨线程关闭已在 closing 的 actor 不抛异常
    host.closeAsync();
    timerScheduler.close();
  }
}
