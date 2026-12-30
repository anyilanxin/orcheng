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

import com.anyilanxin.orcheng.actor.runtime.ActorSchedulingService;
import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFutureCollector;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.EnumMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一组固定的 {@link LaneActor 车道 actor}，每个 {@link ExecutionLane} 一个。
 *
 * <p>池以车道自身的调度提示启动每条车道，并将启动与关闭聚合为单个 future。车道 actor 失败时以新实例
 * 原子替换并按指数退避重新提交（对齐"调度基座随分区存亡"的自愈语义），避免引擎主体仍在运行而调度车道永久死亡导致定时任务静默丢失；
 * 只有超过稳定运行窗口后的新故障才会重置连续失败计数，防止"启动成功→立即失败"绕过重试上限。失败与恢复经 {@link LaneFailureListener} 通知上层。
 *
 * @param <L> 命令生命周期类型（在途去重的命名空间）
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class LanePool<L> {

  private static final Logger LOG = LoggerFactory.getLogger(LanePool.class);
  private static final int MAX_CONSECUTIVE_REBUILD_ATTEMPTS = 5;
  private static final Duration DEFAULT_INITIAL_REBUILD_BACKOFF = Duration.ofMillis(100);
  private static final Duration DEFAULT_MAX_REBUILD_BACKOFF = Duration.ofSeconds(30);
  private static final Duration DEFAULT_STABLE_WINDOW = Duration.ofSeconds(30);

  private static final class FailureState {
    private int consecutiveFailures;
    private long lastFailureNanos;
    private boolean hasFailed;
  }

  private final EnumMap<ExecutionLane, AtomicReference<LaneActor<L>>> actors =
      new EnumMap<>(ExecutionLane.class);
  private final EnumMap<ExecutionLane, FailureState> failureStates =
      new EnumMap<>(ExecutionLane.class);
  private final ActorSchedulingService pool;
  private final TimerSchedulerFactory<L> factory;
  private final int partitionId;
  private final long initialRebuildBackoffMillis;
  private final long maxRebuildBackoffMillis;
  private final long stableWindowNanos;
  private volatile LaneFailureListener failureListener;
  private volatile boolean shuttingDown;

  public LanePool(
      final ActorSchedulingService pool,
      final TimerSchedulerFactory<L> factory,
      final int partitionId) {
    this(
        pool,
        factory,
        partitionId,
        DEFAULT_INITIAL_REBUILD_BACKOFF,
        DEFAULT_MAX_REBUILD_BACKOFF,
        DEFAULT_STABLE_WINDOW);
  }

  LanePool(
      final ActorSchedulingService pool,
      final TimerSchedulerFactory<L> factory,
      final int partitionId,
      final Duration initialRebuildBackoff,
      final Duration maxRebuildBackoff,
      final Duration stableWindow) {
    this.pool = pool;
    this.factory = factory;
    this.partitionId = partitionId;
    this.initialRebuildBackoffMillis = Math.max(0L, initialRebuildBackoff.toMillis());
    this.maxRebuildBackoffMillis =
        Math.max(this.initialRebuildBackoffMillis, maxRebuildBackoff.toMillis());
    this.stableWindowNanos = Math.max(0L, stableWindow.toNanos());
    for (final ExecutionLane lane : ExecutionLane.values()) {
      actors.put(lane, new AtomicReference<>(createActor(lane)));
      failureStates.put(lane, new FailureState());
    }
  }

  /** 注册车道失败/恢复回调。 */
  public void setFailureListener(final LaneFailureListener listener) {
    failureListener = listener;
  }

  /** 返回给定车道当前的车道 actor。 */
  public LaneActor<L> actorFor(final ExecutionLane lane) {
    return actors.get(lane).get();
  }

  /** 启动所有车道 actor，并聚合各提交 future。 */
  public ActorFuture<Void> launch(final ConcurrencyControl cc) {
    return actors.values().stream()
        .map(ref -> pool.submitActor(ref.get(), ref.get().lane().schedulingHints()))
        .collect(new ActorFutureCollector<>(cc))
        .thenApply(ignored -> null);
  }

  /** 关闭所有车道 actor，并聚合各关闭 future；关闭开始后不再重建失败车道，已失败车道容错完成避免拉垮停机链。 */
  public ActorFuture<Void> shutdown(final ConcurrencyControl cc) {
    shuttingDown = true;
    return actors.values().stream()
        .map(AtomicReference::get)
        .map(laneActor -> {
          final ActorFuture<Void> wrapped = cc.createFuture();
          laneActor
              .closeAsync()
              .onComplete(
                  (ignored, error) -> {
                    if (error != null) {
                      if (laneActor.isActorClosed()) {
                        LOG.warn(
                            "Lane actor already failed during shutdown; continuing. [lane: {}]",
                            laneActor.getName(),
                            error);
                        wrapped.complete(null);
                      } else {
                        wrapped.completeExceptionally(error);
                      }
                    } else {
                      wrapped.complete(null);
                    }
                  },
                  // cc 此时可能已进入 CLOSE_REQUESTED/CLOSING 并丢弃外部任务；wrapped 完成线程安全，
                  // 直接内联完成并交由 ActorFutureCollector 经 FutureSlot 唤醒 cc
                  CompletableActorFuture.INLINE_EXECUTOR);
          return wrapped;
        })
        .collect(new ActorFutureCollector<>(cc))
        .thenApply(ignored -> null);
  }

  private LaneActor<L> createActor(final ExecutionLane lane) {
    return new LaneActor<>(lane, factory, partitionId, this::onLaneFailed);
  }

  // 失败 actor 的载体线程上调用; 必须非阻塞
  private void onLaneFailed(final LaneActor<L> failed) {
    if (shuttingDown) {
      return;
    }
    final ExecutionLane lane = failed.lane();
    LOG.error(
        "Lane actor failed and will be rebuilt; scheduled entries on it are lost and will "
            + "be re-triggered by the due-date rescan. [lane: {}]",
        failed.getName());
    final var listener = failureListener;
    if (listener != null) {
      listener.onLaneFailed(lane);
    }
    if (shuttingDown) {
      return;
    }
    final int attempt = nextFailureAttempt(lane);
    if (attempt > MAX_CONSECUTIVE_REBUILD_ATTEMPTS) {
      LOG.error(
          "Lane actor exceeded max consecutive rebuild attempts ({}); giving up until restart. [lane: {}]",
          MAX_CONSECUTIVE_REBUILD_ATTEMPTS,
          lane);
      return;
    }
    final var ref = actors.get(lane);
    final LaneActor<L> rebuilt = createActor(lane);
    // 仅当当前仍是失败实例时替换, 避免覆盖更新的重建
    if (!ref.compareAndSet(failed, rebuilt)) {
      return;
    }
    if (shuttingDown) {
      rebuilt.closeAsync();
      return;
    }
    final long delayMillis = computeBackoffMillis(attempt);
    if (delayMillis == 0L) {
      submitRebuilt(lane, rebuilt);
    } else {
      LOG.info(
          "Scheduling lane actor rebuild after {}ms backoff (attempt {}/{}). [lane: {}]",
          delayMillis,
          attempt,
          MAX_CONSECUTIVE_REBUILD_ATTEMPTS,
          rebuilt.getName());
      final Executor delayed =
          CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS);
      delayed.execute(() -> submitRebuilt(lane, rebuilt));
    }
  }

  private void submitRebuilt(final ExecutionLane lane, final LaneActor<L> rebuilt) {
    if (shuttingDown) {
      rebuilt.closeAsync();
      return;
    }
    try {
      pool.submitActor(rebuilt, lane.schedulingHints())
          .onComplete(
              (ignored, error) -> {
                if (error != null) {
                  LOG.error("Failed to submit rebuilt lane actor. [lane: {}]", lane, error);
                  return;
                }
                if (shuttingDown) {
                  rebuilt.closeAsync();
                  return;
                }
                LOG.info("Lane actor rebuilt successfully. [lane: {}]", rebuilt.getName());
                final var currentListener = failureListener;
                if (currentListener != null) {
                  currentListener.onLaneRecovered(lane);
                }
              },
              CompletableActorFuture.INLINE_EXECUTOR);
    } catch (final RuntimeException e) {
      LOG.error("Synchronous failure submitting rebuilt lane actor. [lane: {}]", lane, e);
      return;
    }
    // 关闭并发复查：若提交瞬间 shutdown 已抢先遍历旧引用，立即补关重建实例避免泄漏
    if (shuttingDown) {
      rebuilt.closeAsync();
    }
  }

  private int nextFailureAttempt(final ExecutionLane lane) {
    final FailureState state = failureStates.get(lane);
    final long now = System.nanoTime();
    synchronized (state) {
      // 不在 submitActor 完成时归零：否则"启动成功→立即失败"会无限绕过重试上限；
      // 仅当距上次失败已稳定运行超过 stableWindowNanos 才视为新一轮故障
      if (state.hasFailed && now - state.lastFailureNanos >= stableWindowNanos) {
        state.consecutiveFailures = 0;
      }
      state.hasFailed = true;
      state.lastFailureNanos = now;
      return ++state.consecutiveFailures;
    }
  }

  private long computeBackoffMillis(final int attempt) {
    if (initialRebuildBackoffMillis == 0L) {
      return 0L;
    }
    long delay = initialRebuildBackoffMillis;
    for (int i = 1; i < attempt && delay < maxRebuildBackoffMillis; i++) {
      delay = delay > maxRebuildBackoffMillis / 2 ? maxRebuildBackoffMillis : delay * 2;
    }
    return Math.min(delay, maxRebuildBackoffMillis);
  }
}
