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
package com.anyilanxin.orcheng.actor.runtime.core;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 调度器指标（registry 为 null 时全部 noop）。
 *
 * <p>计数：actor 生命周期（提交/启动完成/关闭/失败）；job（提交/执行/拒绝, 按 pool 打标）； 定时器（调度/触发/取消）；阻塞外包（提交/完成）。仪表：各池待执行 cell
 * 深度、活跃 actor 数。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class SchedulerMetrics {

  private static final SchedulerMetrics NOOP = new SchedulerMetrics(null, "noop");

  private final MeterRegistry registry;
  private final String schedulerTag;

  private final Counter actorSubmitted;
  private final Counter actorStarted;
  private final Counter actorClosed;
  private final Counter actorFailed;
  private final Counter timerScheduled;
  private final Counter timerFired;
  private final Counter timerCancelled;
  private final Counter blockingSubmitted;
  private final Counter blockingCompleted;
  // 池名 → 该池的 job/drain 计数器。池数量固定且很少，首个 actor 调度注册一次，之后热路径直接字段访问
  private final ConcurrentHashMap<String, JobCounters> jobCounters = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Counter> stealCounters = new ConcurrentHashMap<>();

  /** 单个池的 job 与排空计数器（提交/执行/让位/排空耗时/拒绝，拒绝是冷路径按需注册） */
  static final class JobCounters {
    private final Counter submitted;
    private final Counter executed;
    private final Counter drainYieldedBudget;
    private final Counter drainYieldedDeadline;
    private final Timer drainDuration;
    private final ConcurrentHashMap<String, Counter> rejected = new ConcurrentHashMap<>();

    private JobCounters(
        final MeterRegistry registry, final String schedulerTag, final String pool) {
      submitted =
          Counter.builder(SchedulerMetricsDoc.JOB_SUBMITTED.getName())
              .tags("scheduler", schedulerTag, "pool", pool)
              .description(SchedulerMetricsDoc.JOB_SUBMITTED.getDescription())
              .register(registry);
      executed =
          Counter.builder(SchedulerMetricsDoc.JOB_EXECUTED.getName())
              .tags("scheduler", schedulerTag, "pool", pool)
              .description(SchedulerMetricsDoc.JOB_EXECUTED.getDescription())
              .register(registry);
      drainYieldedBudget =
          Counter.builder(SchedulerMetricsDoc.DRAIN_YIELDED.getName())
              .tags("scheduler", schedulerTag, "pool", pool, "reason", "budget")
              .description(SchedulerMetricsDoc.DRAIN_YIELDED.getDescription())
              .register(registry);
      drainYieldedDeadline =
          Counter.builder(SchedulerMetricsDoc.DRAIN_YIELDED.getName())
              .tags("scheduler", schedulerTag, "pool", pool, "reason", "deadline")
              .description(SchedulerMetricsDoc.DRAIN_YIELDED.getDescription())
              .register(registry);
      drainDuration =
          Timer.builder(SchedulerMetricsDoc.DRAIN_DURATION.getName())
              .tags("scheduler", schedulerTag, "pool", pool)
              .description(SchedulerMetricsDoc.DRAIN_DURATION.getDescription())
              .register(registry);
    }

    void incSubmitted() {
      submitted.increment();
    }

    void incExecuted(final long count) {
      executed.increment(count);
    }

    void incDrainYieldedBudget() {
      drainYieldedBudget.increment();
    }

    void incDrainYieldedDeadline() {
      drainYieldedDeadline.increment();
    }

    void recordDrainDuration(final long durationNanos) {
      drainDuration.record(durationNanos, TimeUnit.NANOSECONDS);
    }

    private void incRejected(
        final MeterRegistry registry,
        final String schedulerTag,
        final String pool,
        final String reason) {
      rejected
          .computeIfAbsent(
              reason,
              key ->
                  Counter.builder(SchedulerMetricsDoc.JOB_REJECTED.getName())
                      .tags("scheduler", schedulerTag, "pool", pool, "reason", key)
                      .description(SchedulerMetricsDoc.JOB_REJECTED.getDescription())
                      .register(registry))
          .increment();
    }
  }

  public static SchedulerMetrics noop() {
    return NOOP;
  }

  public SchedulerMetrics(final MeterRegistry registry, final String schedulerName) {
    this.registry = registry;
    this.schedulerTag = schedulerName;
    if (registry == null) {
      actorSubmitted = actorStarted = actorClosed = actorFailed = null;
      timerScheduled = timerFired = timerCancelled = null;
      blockingSubmitted = blockingCompleted = null;
      return;
    }
    final String[] tags = {"scheduler", schedulerName};
    actorSubmitted =
        Counter.builder(SchedulerMetricsDoc.ACTOR_SUBMITTED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.ACTOR_SUBMITTED.getDescription())
            .register(registry);
    actorStarted =
        Counter.builder(SchedulerMetricsDoc.ACTOR_STARTED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.ACTOR_STARTED.getDescription())
            .register(registry);
    actorClosed =
        Counter.builder(SchedulerMetricsDoc.ACTOR_CLOSED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.ACTOR_CLOSED.getDescription())
            .register(registry);
    actorFailed =
        Counter.builder(SchedulerMetricsDoc.ACTOR_FAILED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.ACTOR_FAILED.getDescription())
            .register(registry);
    timerScheduled =
        Counter.builder(SchedulerMetricsDoc.TIMER_SCHEDULED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.TIMER_SCHEDULED.getDescription())
            .register(registry);
    timerFired =
        Counter.builder(SchedulerMetricsDoc.TIMER_FIRED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.TIMER_FIRED.getDescription())
            .register(registry);
    timerCancelled =
        Counter.builder(SchedulerMetricsDoc.TIMER_CANCELLED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.TIMER_CANCELLED.getDescription())
            .register(registry);
    blockingSubmitted =
        Counter.builder(SchedulerMetricsDoc.BLOCKING_SUBMITTED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.BLOCKING_SUBMITTED.getDescription())
            .register(registry);
    blockingCompleted =
        Counter.builder(SchedulerMetricsDoc.BLOCKING_COMPLETED.getName())
            .tags(tags)
            .description(SchedulerMetricsDoc.BLOCKING_COMPLETED.getDescription())
            .register(registry);
  }

  private final java.util.List<Gauge> registeredGauges =
      new java.util.concurrent.CopyOnWriteArrayList<>();

  /** 注册池深度仪表（待执行 cell 数） */
  public void registerQueueDepthGauge(final String pool, final Supplier<Number> depth) {
    if (registry != null) {
      final Gauge gauge =
          Gauge.builder(SchedulerMetricsDoc.QUEUE_DEPTH.getName(), depth)
              .tags("scheduler", schedulerTag, "pool", pool)
              .description(SchedulerMetricsDoc.QUEUE_DEPTH.getDescription())
              .register(registry);
      registeredGauges.add(gauge);
    }
  }

  /** 注销本调度器注册的全部 Gauge，避免停机后 MeterRegistry 泄漏已停止池引用。 */
  public void close() {
    if (registry != null) {
      for (final Gauge gauge : registeredGauges) {
        registry.remove(gauge);
      }
    }
    registeredGauges.clear();
  }

  public void incActorSubmitted() {
    if (actorSubmitted != null) {
      actorSubmitted.increment();
    }
  }

  public void incActorStarted() {
    if (actorStarted != null) {
      actorStarted.increment();
    }
  }

  public void incActorClosed() {
    if (actorClosed != null) {
      actorClosed.increment();
    }
  }

  public void incActorFailed() {
    if (actorFailed != null) {
      actorFailed.increment();
    }
  }

  public void incTimerScheduled() {
    if (timerScheduled != null) {
      timerScheduled.increment();
    }
  }

  public void incTimerFired() {
    if (timerFired != null) {
      timerFired.increment();
    }
  }

  public void incTimerCancelled() {
    if (timerCancelled != null) {
      timerCancelled.increment();
    }
  }

  public void incBlockingSubmitted() {
    if (blockingSubmitted != null) {
      blockingSubmitted.increment();
    }
  }

  public void incBlockingCompleted() {
    if (blockingCompleted != null) {
      blockingCompleted.increment();
    }
  }

  /** job 提交（按池打标） */
  public void incJobSubmitted(final String pool) {
    if (registry == null) {
      return;
    }
    jobCounters(pool).submitted.increment();
  }

  /** job 执行成功（按池打标） */
  public void incJobExecuted(final String pool) {
    if (registry == null) {
      return;
    }
    jobCounters(pool).executed.increment();
  }

  /** job 拒绝（按池 + 原因打标: ACTOR_CLOSED / ACTOR_FAILED） */
  public void incJobRejected(final String pool, final String reason) {
    if (registry == null) {
      return;
    }
    jobCounters(pool).incRejected(registry, schedulerTag, pool, reason);
  }

  /** 平台池工作窃取计数器（池构造时缓存一次，热路径直接 increment；registry 为 null 返回 null） */
  Counter stealCounter(final String pool) {
    if (registry == null) {
      return null;
    }
    Counter counter = stealCounters.get(pool);
    if (counter == null) {
      counter =
          stealCounters.computeIfAbsent(
              pool,
              key ->
                  Counter.builder(SchedulerMetricsDoc.STEAL_COUNT.getName())
                      .tags("scheduler", schedulerTag, "pool", key)
                      .description(SchedulerMetricsDoc.STEAL_COUNT.getDescription())
                      .register(registry));
    }
    return counter;
  }

  /** 每个 job 的必经路径：先 get，未注册才走 computeIfAbsent（后者每次都要构造捕获 lambda）；registry 为 null 时返回 null */
  JobCounters jobCounters(final String pool) {
    if (registry == null) {
      return null;
    }
    JobCounters counters = jobCounters.get(pool);
    if (counters == null) {
      counters =
          jobCounters.computeIfAbsent(pool, key -> new JobCounters(registry, schedulerTag, key));
    }
    return counters;
  }
}
