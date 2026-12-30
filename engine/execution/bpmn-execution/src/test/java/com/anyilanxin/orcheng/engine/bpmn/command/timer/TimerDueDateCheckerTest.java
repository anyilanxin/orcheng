/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.timer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.runtime.core.Phases;
import com.anyilanxin.orcheng.actor.scheduling.BufferedCommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandRecord;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler.RetargetableTimerHandle;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.engine.bpmn.scheduling.BusinessCommandEnvelopeFactory;
import com.anyilanxin.orcheng.engine.bpmn.scheduling.EngineRegistryMetrics;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository.TimerIndexVisitor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** {@link TimerDueDateChecker} 热窗索引、极简触发命令、有界流水线、事件唤醒与回滚闭环回归测试。 */
class TimerDueDateCheckerTest {

  @Test
  void shouldLoadFromPureIndexAndEmitMinimalTriggerCommand() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              final TimerIndexVisitor visitor = invocation.getArgument(2);
              visitor.visit(900L, 42L);
              return -1L;
            });
    final var handle = mock(RetargetableTimerHandle.class);
    final var scheduler = mockScheduler(handle);
    final var checker = new TimerDueDateChecker(repository, clock);
    final var registry = timerRegistry();
    checker.onRecovered(new SchedulerContext<>(scheduler, 1, TimerClock.passthrough(clock)));
    verify(handle).wakeNow();
    clearInvocations(handle);

    final var batch = execute(checker, registry);

    assertEquals(1, batch.entries().size());
    verify(repository, never()).processTimersWithDueDateBefore(anyLong(), any());
    verify(repository, never()).processTimersWithDueDateBefore(anyLong(), any(), any());
    verify(repository, never()).processTimersWithDueDateBefore(anyLong(), anyLong(), any(), any());
    // 校验极简 TRIGGER 快照：只含 timerId/dueDate/空 processDefinitionKey，体积远小于整包 Record
    final var command = (CommandRecord) batch.entries().getFirst();
    final var metadataLength = command.metadata().getLength();
    final var frame = new UnsafeBuffer(new byte[command.getLength()]);
    command.metadata().write(frame, 0);
    command.valueSnapshot().write(frame, metadataLength);
    final var decoded = new TimerEventRecord();
    decoded.wrap(frame, metadataLength, command.valueSnapshot().getLength());
    assertEquals(42L, decoded.getTimerId());
    assertEquals(900L, decoded.getDueDate());
    final var fullRecord =
        new TimerEventRecord()
            .setTimerId(42L)
            .setDueDate(900L)
            .setProcessDefinitionKey("Process_my0bewsj95y87p2")
            .setActivityDefinitionKey("BoundaryEvent_48a33gf")
            .setTimerType("DURATION")
            .setTimerContent("PT15S")
            .setTenantId("<default>");
    assertTrue(
        command.valueSnapshot().getLength() < fullRecord.getLength(),
        "极简 TRIGGER 负载应明显小于完整 Record: minimal="
            + command.valueSnapshot().getLength()
            + ", full="
            + fullRecord.getLength());
    // 热窗为空且冷层已穷尽：本次有发送则保留一次 40ms 确认扫描
    verify(handle).retarget(1_040L);
  }

  @Test
  void shouldServeCreatesAndCancelsFromHotIndexWithoutTouchingRocksDb() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker = new TimerDueDateChecker(repository, clock);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    // 恢复首扫一次后冷层已置 Long.MAX_VALUE
    assertTrue(execute(checker, registry).isEmpty());
    clearInvocations(repository, handle);

    checker.onTimerCreated(1L, 1_500L);
    checker.onTimerCreated(2L, 1_800L);
    checker.onTimerCanceled(1L);
    verify(handle).retargetEarlier(1_500L);

    clock.advance(600); // 1600: id=1 已取消，id=2 未到期
    assertTrue(execute(checker, registry).isEmpty());
    verify(repository, never()).scanDueDateIndex(anyLong(), anyLong(), any());
    verify(handle).retarget(1_800L);

    clock.advance(200); // 1800: id=2 到期触发
    final var batch = execute(checker, registry);
    assertEquals(1, batch.entries().size());
    assertEquals(2L, ((CommandRecord) batch.entries().getFirst()).key());
    verify(repository, never()).scanDueDateIndex(anyLong(), anyLong(), any());
  }

  @Test
  void shouldThrottleAtInFlightLimitAndWakeImmediatelyAtLowWatermark() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker =
        new TimerDueDateChecker(
            repository, clock, 64, 48, 16, 64, 60_000L, 5_000L, 3, 1);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry); // coldFloor -> Long.MAX_VALUE
    for (int i = 1; i <= 5; i++) {
      checker.onTimerCreated(i, 900L);
    }
    clearInvocations(handle);

    // 达到在途上限 3：本轮只发 3 条，置 throttledByInFlight=true 并以 200ms 保底
    final var firstBatch = execute(checker, registry);
    assertEquals(3, firstBatch.entries().size());
    assertEquals(2, checker.hotSize());
    assertTrue(checker.isThrottledByInFlight());
    verify(handle).retarget(1_200L);
    clearInvocations(handle);

    // 剩余在途 2 (> lowWatermark 1)：不唤醒
    checker.onTimerProcessed(1L, 900L, true, 2);
    assertTrue(checker.isThrottledByInFlight());
    verify(handle, never()).retargetEarlier(anyLong());

    // 剩余在途降至低水位 1：亚毫秒级即时唤醒续推剩余 2 条
    checker.onTimerProcessed(2L, 900L, true, 1);
    assertFalse(checker.isThrottledByInFlight());
    verify(handle).retargetEarlier(1_000L);
  }

  @Test
  void shouldRequeueTimerOnTransactionRollbackAndColdFloorOnAppendRollback() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker = new TimerDueDateChecker(repository, clock);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry);
    checker.onTimerCreated(77L, 900L);
    clearInvocations(handle);

    final var staged = registry.stage();
    final var collector =
        new BufferedCommandCollector<>(
            new BusinessCommandEnvelopeFactory(), (_, _) -> true, staged);
    final var batch = checker.execute(collector);
    staged.commit();
    assertEquals(1, batch.entries().size());
    assertEquals(0, checker.hotSize());

    // 主引擎事务回滚：重新投入 77L 并在 +40ms 确认间隔后唤醒
    registry.remove(TimerLifeCycle.TRIGGER, 77L);
    checker.onTimerProcessed(77L, 900L, false, 0);
    verify(handle).retargetEarlier(1_040L);

    final var retried = execute(checker, registry);
    assertEquals(1, retried.entries().size());
    assertEquals(77L, ((CommandRecord) retried.entries().getFirst()).key());

    // EventLog append 失败回滚：通过 onRollback 压低冷层水位并 +40ms 重扫
    clearInvocations(handle);
    final var staged2 = registry.stage();
    final var collector2 =
        new BufferedCommandCollector<>(
            new BusinessCommandEnvelopeFactory(), (_, _) -> true, staged2);
    checker.onTimerCreated(88L, 800L);
    checker.execute(collector2);
    // 模拟 OrderedTimerScheduler 在 append 失败时回调 rollbackCallback
    // 直接通过反射调用 BufferedCommandCollector#rollbackCallback()
    try {
      final var method = BufferedCommandCollector.class.getDeclaredMethod("rollbackCallback");
      method.setAccessible(true);
      final var cb = (Runnable) method.invoke(collector2);
      cb.run();
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
    verify(handle).retargetEarlier(1_040L);
    assertEquals(Long.MAX_VALUE, checker.coldFloorDueDate());
    // 排空后 coldFloor 回退至 800L
    when(repository.scanDueDateIndex(anyLong(), eq(800L), any())).thenReturn(-1L);
    execute(checker, registry);
    verify(repository).scanDueDateIndex(anyLong(), eq(800L), any());
  }

  @Test
  void shouldDrainEarlierOverdueColdTimersEvenWhenHotIndexIsFullOfFutureTimers() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              final long upperBound = invocation.getArgument(0);
              final long start = invocation.getArgument(1);
              final TimerIndexVisitor visitor = invocation.getArgument(2);
              if (start == 900L && upperBound >= 900L) {
                visitor.visit(900L, 99L);
              }
              return -1L;
            });
    final var handle = mock(RetargetableTimerHandle.class);
    // 热窗容量=2，填满未来定时器后再进来一个已逾期 900L 的定时器
    final var checker =
        new TimerDueDateChecker(
            repository, clock, 2, 2, 1, 16, 60_000L, 5_000L, 10, 5);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry);
    checker.onTimerCreated(1L, 50_000L);
    checker.onTimerCreated(2L, 51_000L);
    checker.onTimerCreated(99L, 900L); // 堆满溢出进入 coldFloor=900L

    final var batch = execute(checker, registry);
    assertEquals(1, batch.entries().size());
    assertEquals(99L, ((CommandRecord) batch.entries().getFirst()).key());
    assertEquals(2, checker.hotSize());
  }

  @Test
  void shouldFoldFarFutureTimerIntoColdTierAndWakeAtLookahead() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker = new TimerDueDateChecker(repository, clock);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry);
    clearInvocations(handle);

    final long farDue = 1_000L + 120_000L; // 超过 60s 地平线
    checker.onTimerCreated(10L, farDue);
    verify(handle).retargetEarlier(farDue - TimerDueDateChecker.DEFAULT_REFILL_LOOKAHEAD_MS);

    assertTrue(execute(checker, registry).isEmpty());
    assertEquals(0, checker.hotSize());
    assertEquals(farDue, checker.coldFloorDueDate());
    verify(handle).retarget(farDue - TimerDueDateChecker.DEFAULT_REFILL_LOOKAHEAD_MS);
  }

  @Test
  void shouldPropagateScanFailureWithoutReschedulingInPlace() {
    final var clock = new MutableClock(1_000);
    final var failure = new IllegalStateException("storage read failed");
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker = failingChecker(clock, failure, handle);
    clearInvocations(handle);

    final var collector =
        new BufferedCommandCollector<>(
            new BusinessCommandEnvelopeFactory(), (_, _) -> true, timerRegistry().stage());
    assertSame(failure, assertThrows(IllegalStateException.class, () -> checker.execute(collector)));
    verify(handle, never()).retarget(anyLong());
  }

  @Test
  void shouldFailTheSchedulingLaneActorWhenScanFailsOnIt() throws Exception {
    final var clock = new MutableClock(1_000);
    final var failure = new IllegalStateException("storage read failed");
    final var checker = failingChecker(clock, failure, mock(RetargetableTimerHandle.class));
    final var scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("lane-fail")
            .build();
    scheduler.start();
    try {
      final AtomicReference<ActorControl> lane = new AtomicReference<>();
      scheduler
          .submitActor(
              new Actor() {
                @Override
                public String getName() {
                  return "lane";
                }

                @Override
                protected void onActorStarting() {
                  lane.set(actor);
                }
              })
          .get(10, TimeUnit.SECONDS);
      final CompletableFuture<Throwable> outcome = new CompletableFuture<>();
      lane.get()
          .run(
              () -> {
                try {
                  checker.execute(
                      new BufferedCommandCollector<>(
                          new BusinessCommandEnvelopeFactory(),
                          (_, _) -> true,
                          timerRegistry().stage()));
                  outcome.complete(null);
                } catch (final Throwable t) {
                  outcome.complete(t);
                }
              });

      assertSame(failure, outcome.get(10, TimeUnit.SECONDS));
      assertEquals(Phases.FAILED, lane.get().getLifecyclePhase());
    } finally {
      scheduler.close();
    }
  }

  @Test
  void shouldNotLivelockWhenAllOverdueColdTimersAreInFlightAfterRearm() {
    final var clock = new MutableClock(1_000);
    final long[][] index = {{900L, 1L}, {900L, 2L}, {900L, 3L}};
    final int[] scans = {0};
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              scans[0]++;
              assertTrue(scans[0] <= 10, "冷层全在途不应重复空转扫描: scans=" + scans[0]);
              final long upperBound = invocation.getArgument(0);
              final long start = invocation.getArgument(1);
              final TimerIndexVisitor visitor = invocation.getArgument(2);
              for (final long[] entry : index) {
                if (start >= 0 && entry[0] < start) {
                  continue;
                }
                if (entry[0] > upperBound) {
                  return entry[0];
                }
                if (!visitor.visit(entry[0], entry[1])) {
                  return entry[0];
                }
              }
              return -1L;
            });
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker =
        new TimerDueDateChecker(repository, clock, 64, 48, 16, 64, 60_000L, 5_000L, 10, 5);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));

    // 首轮：3 条全部发出且处于在途
    assertEquals(3, execute(checker, registry).entries().size());
    // 模拟车道重建：重置冷层水位为 MIN_VALUE，但 3 条仍在 pendingCommandRegistry 中
    checker.rearm();
    scans[0] = 0;

    final var batch = execute(checker, registry);
    assertTrue(batch.isEmpty());
    assertEquals(1, scans[0]);
    assertEquals(Long.MAX_VALUE, checker.coldFloorDueDate());

    // 若其中一条最终事务回滚，onTimerProcessed 会重新投入并在下轮补发
    registry.remove(TimerLifeCycle.TRIGGER, 2L);
    checker.onTimerProcessed(2L, 900L, false, 2);
    final var retried = execute(checker, registry);
    assertEquals(1, retried.entries().size());
    assertEquals(2L, ((CommandRecord) retried.entries().getFirst()).key());
  }

  @Test
  void shouldSkipRefillWhenHotIndexAtOrAboveHighWater() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    // hotCapacity=4, refillHighWater=2, refillLowWater=1
    final var checker =
        new TimerDueDateChecker(repository, clock, 4, 2, 1, 16, 60_000L, 5_000L, 10, 5);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry);
    checker.onTimerCreated(1L, 3_000L);
    checker.onTimerCreated(2L, 3_100L);
    checker.onTimerCreated(3L, 3_200L);
    // 外部排程将 coldFloor 压至临近未来 4_000L（未到期）
    checker.schedule(4_000L);
    clearInvocations(repository);

    assertTrue(execute(checker, registry).isEmpty());
    assertEquals(3, checker.hotSize());
    // hotSize(3) >= refillHighWater(2) 且 coldFloor 未到期：不触发无效 RocksDB 补窗 seek
    verify(repository, never()).scanDueDateIndex(anyLong(), anyLong(), any());
  }

  @Test
  void shouldCoalesceTimersWithinWindowIntoSingleBatch() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenReturn(-1L);
    final var handle = mock(RetargetableTimerHandle.class);
    final var checker = new TimerDueDateChecker(repository, clock, 5L);
    final var registry = timerRegistry();
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    execute(checker, registry);
    clearInvocations(handle);

    checker.onTimerCreated(1L, 1_500L);
    checker.onTimerCreated(2L, 1_503L);
    checker.onTimerCreated(3L, 1_505L);
    // 合并窗口 5ms：队首 1500 的唤醒目标延后至 1505
    verify(handle).retargetEarlier(1_505L);

    clock.advance(505); // 1505: 3 条全部到期，一次合并入同一批
    final var batch = execute(checker, registry);
    assertEquals(3, batch.entries().size());
  }

  @Test
  void shouldHoldStartTimersWhenGateClosedWithoutBlockingActivityTimersAndFlushOnOpen() {
    final var clock = new MutableClock(1_000);
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.isStartTimer(10L)).thenReturn(true);
    when(repository.isStartTimer(20L)).thenReturn(false);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any()))
        .thenAnswer(
            invocation -> {
              final long start = invocation.getArgument(1);
              final TimerIndexVisitor visitor = invocation.getArgument(2);
              if (start <= 800L) {
                visitor.visit(800L, 10L);
              }
              visitor.visit(900L, 20L);
              return -1L;
            });
    final var handle = mock(RetargetableTimerHandle.class);
    final var scheduler = mockScheduler(handle);
    final var checker = new TimerDueDateChecker(repository, clock, 0L, false);
    final var registry = timerRegistry();
    checker.onRecovered(new SchedulerContext<>(scheduler, 2, TimerClock.passthrough(clock)));
    clearInvocations(handle);

    // 关闸期间：开始定时 10L 被暂缓，但排在后面的活动定时 20L 照常触发
    final var batchClosed = execute(checker, registry);
    assertEquals(1, batchClosed.entries().size());
    final var emittedCmd = (CommandRecord) batchClosed.entries().getFirst();
    assertEquals(20L, emittedCmd.key());
    assertFalse(checker.isStartTimerGateOpen());

    // 开闸：立刻拉回 coldFloor 并唤醒，补触发被扣住的开始定时 10L
    checker.openStartTimerGate();
    assertTrue(checker.isStartTimerGateOpen());
    verify(handle).wakeNow();
    clearInvocations(repository);

    final var batchOpened = execute(checker, registry);
    assertTrue(batchOpened.entries().stream().anyMatch(e -> ((CommandRecord) e).key() == 10L));
    // 稳态开闸后短路，零额外 isStartTimer 点查
    verify(repository, never()).isStartTimer(anyLong());
  }

  private static CommandBatch execute(
      final TimerDueDateChecker checker, final BoundedPendingCommandRegistry<ValueLifeCycle> registry) {
    final var staged = registry.stage();
    final var collector =
        new BufferedCommandCollector<>(
            new BusinessCommandEnvelopeFactory(), (_, _) -> true, staged);
    final var batch = checker.execute(collector);
    staged.commit();
    return batch;
  }

  private static TimerDueDateChecker failingChecker(
      final MutableClock clock,
      final RuntimeException failure,
      final RetargetableTimerHandle handle) {
    final var repository = mock(ImmutableTimerEventRepository.class);
    when(repository.scanDueDateIndex(anyLong(), anyLong(), any())).thenThrow(failure);
    final var checker = new TimerDueDateChecker(repository, clock);
    checker.onRecovered(
        new SchedulerContext<>(mockScheduler(handle), 1, TimerClock.passthrough(clock)));
    return checker;
  }

  @SuppressWarnings("unchecked")
  private static TimerScheduler<ValueLifeCycle> mockScheduler(
      final RetargetableTimerHandle handle) {
    final TimerScheduler<ValueLifeCycle> scheduler = mock(TimerScheduler.class);
    when(scheduler.createRetargetable(any(TimerJob.class), anyLong())).thenReturn(handle);
    return scheduler;
  }

  private static BoundedPendingCommandRegistry<ValueLifeCycle> timerRegistry() {
    return BoundedPendingCommandRegistry.forIntents(
        new EngineRegistryMetrics(new SimpleMeterRegistry(), 1), TimerLifeCycle.TRIGGER);
  }

  private static final class MutableClock implements InstantSource {
    private long currentMillis;

    private MutableClock(final long currentMillis) {
      this.currentMillis = currentMillis;
    }

    void advance(final long millis) {
      currentMillis += millis;
    }

    @Override
    public Instant instant() {
      return Instant.ofEpochMilli(currentMillis);
    }

    @Override
    public long millis() {
      return currentMillis;
    }
  }
}
