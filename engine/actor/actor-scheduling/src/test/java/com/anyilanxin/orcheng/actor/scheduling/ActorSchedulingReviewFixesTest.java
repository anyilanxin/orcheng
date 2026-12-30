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
package com.anyilanxin.orcheng.actor.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedKeySet;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import java.time.Duration;
import java.time.InstantSource;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.agrona.collections.LongHashSet;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

@DisplayName("actor-scheduling 审查修复回归测试（S3–S8）")
class ActorSchedulingReviewFixesTest {

  private ActorScheduler scheduler;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
  }

  @Test
  @DisplayName("S3: BoundedKeySet.addAll 在 incoming 与现有集合有交集时不得突破 capacity")
  void boundedKeySetAddAllNeverExceedsCapacity() {
    final var set = new BoundedKeySet(5);
    for (long i = 1; i <= 5; i++) {
      set.add(i);
    }
    final var incoming = new LongHashSet();
    incoming.add(1L);
    incoming.add(2L);
    incoming.add(6L);
    incoming.add(7L);
    incoming.add(8L);
    set.addAll(incoming);
    assertThat(set.size()).isLessThanOrEqualTo(5);
    assertThat(set.contains(1L)).isTrue();
    assertThat(set.contains(2L)).isTrue();
    assertThat(set.contains(6L)).isTrue();
    assertThat(set.contains(7L)).isTrue();
    assertThat(set.contains(8L)).isTrue();
  }

  @Test
  @DisplayName("S6: StagedRegistry.remove/clear 显式抛 UnsupportedOperationException，rollback 正常")
  void stagedRegistryRejectsUnsupportedMutations() {
    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var staged = registry.stage();
    staged.add(TestDomain.LifeCycle.TRIGGER, 1L);
    assertThatThrownBy(() -> staged.remove(TestDomain.LifeCycle.TRIGGER, 1L))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(staged::clear).isInstanceOf(UnsupportedOperationException.class);
    staged.rollback();
    assertThat(staged.contains(TestDomain.LifeCycle.TRIGGER, 1L)).isFalse();
  }

  @Test
  @DisplayName("S8: HeapCommandBatch 复用只读 entries 视图且 isEmpty 直接返回")
  void heapCommandBatchCachesEntriesViewAndIsEmpty() {
    final var batch = new HeapCommandBatch((count, bytes) -> true);
    assertThat(batch.isEmpty()).isTrue();
    assertThat(batch.entries()).isSameAs(batch.entries());

    final var meta = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[4]));
    final var val = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[8]));
    assertThat(batch.tryAppend(1L, -1, meta, val)).isTrue();
    assertThat(batch.isEmpty()).isFalse();
    assertThat(batch.entries()).hasSize(1);
    assertThat(batch.byteSize()).isEqualTo(12);
  }

  @Test
  @Timeout(10)
  @DisplayName("S4/S7: abortCondition 为真时跳过执行与指标但保持周期链不断；恢复后正常执行并记录纳秒耗时")
  void periodicScheduleSurvivesAbortAndSkipsMetricsWhenAborted() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("s4-s7")
            .build();
    scheduler.start();

    final AtomicBoolean abort = new AtomicBoolean(true);
    final AtomicInteger lagObs = new AtomicInteger();
    final AtomicInteger runTimeNanosObs = new AtomicInteger();
    final AtomicInteger jobRuns = new AtomicInteger();
    final CountDownLatch jobRan = new CountDownLatch(1);
    final var metrics =
        new TimerMetrics() {
          @Override
          public void onEnqueue() {}

          @Override
          public void onDequeue() {}

          @Override
          public void observeLag(final long lagMillis) {
            lagObs.incrementAndGet();
          }

          @Override
          public void observeRunTime(final long tookMillis) {}

          @Override
          public void observeRunTimeNanos(final long tookNanos) {
            runTimeNanosObs.incrementAndGet();
          }
        };

    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var sched =
        new OrderedTimerScheduler<>(
            () -> ExecutionPhase.RUNNING,
            abort::get,
            () -> null,
            registry,
            TestDomain.ENVELOPE_FACTORY,
            InstantSource.system(),
            Duration.ofMillis(20),
            metrics,
            LoggerFactory.getLogger(ActorSchedulingReviewFixesTest.class));

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            sched.attach(actor);
          }

          @Override
          protected void onActorClosing() {
            sched.close();
          }
        };
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var handle =
        sched.scheduleEvery(
            Duration.ofMillis(20),
            collector -> {
              jobRuns.incrementAndGet();
              jobRan.countDown();
              return collector.build();
            });

    // abort=true 期间空转多轮：不执行、不记 lag/runTime，但周期链不断
    Thread.sleep(100L);
    assertThat(jobRuns.get()).isZero();
    assertThat(lagObs.get()).isZero();
    assertThat(runTimeNanosObs.get()).isZero();

    // 解除 abort 后应立即恢复执行并记录纳秒耗时
    abort.set(false);
    assertThat(jobRan.await(5, TimeUnit.SECONDS)).isTrue();
    handle.cancel();
    assertThat(lagObs.get()).isGreaterThanOrEqualTo(1);
    assertThat(runTimeNanosObs.get()).isGreaterThanOrEqualTo(1);
    actor.close();
  }

  @Test
  @Timeout(10)
  @DisplayName("S5: 截止时间接近 Long.MAX_VALUE 时 headWake 不溢出忙旋")
  void headWakeDoesNotOverflowNearLongMax() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(1)
            .setSchedulerName("s5-overflow")
            .build();
    scheduler.start();

    final AtomicInteger executed = new AtomicInteger();
    final var registry =
        BoundedPendingCommandRegistry.forIntents(
            lifeCycle -> size -> {}, TestDomain.LifeCycle.TRIGGER);
    final var sched =
        new OrderedTimerScheduler<>(
            () -> ExecutionPhase.RUNNING,
            () -> false,
            () -> null,
            registry,
            TestDomain.ENVELOPE_FACTORY,
            InstantSource.system(),
            Duration.ofMillis(50),
            TimerMetrics.noop(),
            LoggerFactory.getLogger(ActorSchedulingReviewFixesTest.class));

    final Actor actor =
        new Actor() {
          @Override
          protected void onActorStarting() {
            sched.attach(actor);
          }

          @Override
          protected void onActorClosing() {
            sched.close();
          }
        };
    scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

    final var handle = sched.scheduleAt(Long.MAX_VALUE - 5, executed::incrementAndGet);
    Thread.sleep(100L);
    assertThat(executed.get()).isZero();
    handle.cancel();
    actor.close();
  }
}
