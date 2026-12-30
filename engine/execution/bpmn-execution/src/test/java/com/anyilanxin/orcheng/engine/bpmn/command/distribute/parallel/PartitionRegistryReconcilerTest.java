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
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.DispatchPartitionRegistryClient.DispatchPartitionSnapshot;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;

/** 1 分区启动稳态对账器单元测试：actor 线程封闭、非稳态跳过、写入失败重试、全部成功后停表。 */
class PartitionRegistryReconcilerTest {

  @Test
  @SuppressWarnings("unchecked")
  void shouldSkipUnstableSnapshotAndReconcileDiffOnceStable() {
    final var client = mock(DispatchPartitionRegistryClient.class);
    final Function<List<Integer>, ActorFuture<Void>> registerAction = mock(Function.class);
    final IntFunction<ActorFuture<Void>> removeAction = mock(IntFunction.class);
    when(registerAction.apply(any())).thenReturn(CompletableActorFuture.completed());
    when(removeAction.apply(anyInt())).thenReturn(CompletableActorFuture.completed());

    final var scheduler = mock(TimerScheduler.class);
    final var handle = mock(TimerScheduler.TimerHandle.class);
    when(scheduler.scheduleEvery(any(), any(TimerJob.class))).thenReturn(handle);

    // 1. 非稳态（存在在途初始化/扩缩容计划）：跳过不写任何命令，保持未收敛待重试
    when(client.queryBusinessPartitions())
        .thenReturn(
            CompletableFuture.completedFuture(
                new DispatchPartitionSnapshot(false, Set.of(1, 2, 3, 4, 5))));

    final var reconciler =
        new PartitionRegistryReconciler(
            () -> List.of(2, 3, 6), () -> client, Runnable::run, registerAction, removeAction);
    reconciler.onRecovered(new SchedulerContext<>(scheduler, 1, null));

    assertFalse(reconciler.isReconciled());
    verify(registerAction, never()).apply(any());
    verify(removeAction, never()).apply(anyInt());
    verify(handle, never()).cancel();

    // 2. 拓扑稳态收敛后：补登记 missing=[4,5]，删除 extra=[6]，全部 Future 完成后停止本任期定时
    when(client.queryBusinessPartitions())
        .thenReturn(
            CompletableFuture.completedFuture(
                new DispatchPartitionSnapshot(true, Set.of(1, 2, 3, 4, 5))));
    reconciler.reconcileOnce();

    assertTrue(reconciler.isReconciled());
    verify(registerAction).apply(eq(List.of(4, 5)));
    verify(removeAction).apply(6);
    verify(handle).cancel();
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldKeepRetryingWhenRegisterFutureFailsAndStopOnlyAfterAllSucceed() {
    final var client = mock(DispatchPartitionRegistryClient.class);
    final Function<List<Integer>, ActorFuture<Void>> registerAction = mock(Function.class);
    final IntFunction<ActorFuture<Void>> removeAction = mock(IntFunction.class);
    when(client.queryBusinessPartitions())
        .thenReturn(
            CompletableFuture.completedFuture(
                new DispatchPartitionSnapshot(true, Set.of(1, 2, 3, 4, 5))));

    final CompletableActorFuture<Void> failedRegister = new CompletableActorFuture<>();
    failedRegister.completeExceptionally(new IllegalStateException("append rejected"));
    when(registerAction.apply(eq(List.of(4, 5))))
        .thenReturn(failedRegister)
        .thenReturn(CompletableActorFuture.completed());

    final var scheduler = mock(TimerScheduler.class);
    final var handle = mock(TimerScheduler.TimerHandle.class);
    when(scheduler.scheduleEvery(any(), any(TimerJob.class))).thenReturn(handle);

    final var reconciler =
        new PartitionRegistryReconciler(
            () -> List.of(2, 3), () -> client, Runnable::run, registerAction, removeAction);
    reconciler.onRecovered(new SchedulerContext<>(scheduler, 1, null));

    // 首轮写入失败：保持未收敛且不取消定时器
    assertFalse(reconciler.isReconciled());
    verify(handle, never()).cancel();
    verify(registerAction, times(1)).apply(eq(List.of(4, 5)));

    // 下一轮重试成功：置已收敛并停止本任期定时
    reconciler.reconcileOnce();
    assertTrue(reconciler.isReconciled());
    verify(registerAction, times(2)).apply(eq(List.of(4, 5)));
    verify(handle).cancel();
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldCleanUpOrphanBootstrappingPinsAndPromoteStuckBootstrappingOnceStable() {
    final var client = mock(DispatchPartitionRegistryClient.class);
    final Function<List<Integer>, ActorFuture<Void>> registerAction = mock(Function.class);
    final IntFunction<ActorFuture<Void>> removeAction = mock(IntFunction.class);
    when(registerAction.apply(any())).thenReturn(CompletableActorFuture.completed());
    when(removeAction.apply(anyInt())).thenReturn(CompletableActorFuture.completed());

    final var scheduler = mock(TimerScheduler.class);
    final var handle = mock(TimerScheduler.TimerHandle.class);
    when(scheduler.scheduleEvery(any(), any(TimerJob.class))).thenReturn(handle);

    // 稳态权威名单为 {1, 2, 3}；活跃受管仅 {2}，台账全集含 {2, 3(卡在 bootstrapping), 4(扩容失败遗留孤儿 bootstrapping)}
    when(client.queryBusinessPartitions())
        .thenReturn(
            CompletableFuture.completedFuture(
                new DispatchPartitionSnapshot(true, Set.of(1, 2, 3))));

    final var reconciler =
        new PartitionRegistryReconciler(
            () -> List.of(2),
            () -> List.of(2, 3, 4),
            () -> client,
            Runnable::run,
            registerAction,
            removeAction);
    reconciler.onRecovered(new SchedulerContext<>(scheduler, 1, null));

    assertTrue(reconciler.isReconciled());
    verify(registerAction).apply(eq(List.of(3)));
    verify(removeAction).apply(4);
    verify(handle).cancel();
  }
}
