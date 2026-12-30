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
package com.anyilanxin.orcheng.cluster.dispatch.command.delayed;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler.RetargetableTimerHandle;
import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed.DelayedRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedLifeCycle;
import com.anyilanxin.orcheng.store.admin.modules.delayed.DelayedStore;
import java.time.Instant;
import java.time.InstantSource;
import org.junit.jupiter.api.Test;

/** 延迟检查器单槽 {@link RetargetableTimerHandle} 与事件驱动唤醒回归测试。 */
class DelayedDelayCheckerTest {

  @Test
  @SuppressWarnings("unchecked")
  void shouldDelegateSchedulingToSingleRetargetableHandle() {
    final var clock = new MutableClock(1_000);
    final var handle = mock(RetargetableTimerHandle.class);
    final TimerScheduler<AdminValueLifeCycle> scheduler = mock(TimerScheduler.class);
    when(scheduler.createRetargetable(any(TimerJob.class), eq(1L))).thenReturn(handle);
    final var store = mock(DelayedStore.class);
    final var checker = new DelayedDelayChecker(store, clock);
    checker.onRecovered(new SchedulerContext<>(scheduler, 1, TimerClock.passthrough(clock)));
    verify(handle).wakeNow();
    clearInvocations(handle);

    checker.schedule(clock.millis() + 15_000);
    verify(handle).retargetEarlier(16_000L);

    checker.schedule(-1L);
    verify(handle).wakeNow();
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldBackOffToFallbackIntervalAndWakeImmediatelyOnHeadCompletion() {
    final var clock = new MutableClock(1_000);
    final var record = new DelayedRecord().setDelayedId(42L).setDueDate(900L);
    final var handle = mock(RetargetableTimerHandle.class);
    final TimerScheduler<AdminValueLifeCycle> scheduler = mock(TimerScheduler.class);
    when(scheduler.createRetargetable(any(TimerJob.class), anyLong())).thenReturn(handle);
    final var store = mock(DelayedStore.class);
    when(store.processDelayBefore(anyLong(), any()))
        .thenAnswer(
            invocation -> {
              final DelayedStore.DispatchDelayVisitor visitor = invocation.getArgument(1);
              return visitor.visit(record) ? -1L : record.getDueDate();
            });
    final var checker = new DelayedDelayChecker(store, clock);
    checker.onRecovered(new SchedulerContext<>(scheduler, 1, TimerClock.passthrough(clock)));
    clearInvocations(handle);

    final CommandCollector<AdminValueLifeCycle> collector = mock(CommandCollector.class);
    final var emptyBatch = mock(CommandBatch.class);
    when(emptyBatch.isEmpty()).thenReturn(true);
    when(collector.isPending(DelayedLifeCycle.TRIGGER, 42L)).thenReturn(true);
    when(collector.build()).thenReturn(emptyBatch);

    checker.execute(collector);
    verify(collector, never()).appendCommand(anyLong(), any(), any());
    verify(handle).retarget(1_200L);
    clearInvocations(handle);

    // 其他 key 释放不触发唤醒；命中阻塞队首 42L 时立即唤醒
    checker.onDelayedProcessed(99L);
    verify(handle, never()).retargetEarlier(anyLong());

    checker.onDelayedProcessed(42L);
    verify(handle).retargetEarlier(1_000L);
  }

  private static final class MutableClock implements InstantSource {
    private long currentMillis;

    private MutableClock(final long currentMillis) {
      this.currentMillis = currentMillis;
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
