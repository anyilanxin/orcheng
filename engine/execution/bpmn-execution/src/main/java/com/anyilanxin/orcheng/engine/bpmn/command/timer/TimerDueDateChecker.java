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
package com.anyilanxin.orcheng.engine.bpmn.command.timer;

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerCheckerAware;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler.RetargetableTimerHandle;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository;
import java.time.Duration;
import java.time.InstantSource;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 高吞吐低延迟定时器到期检查器：
 *
 * <ul>
 *   <li>单槽可重定向唤醒（{@link RetargetableTimerHandle}）：高频提前唤醒零对象分配、原位重排、无 cancel 墓碑；
 *   <li>热窗口内存最小堆（{@link HotTimerIndex}）+ 无锁 SPSC 变更环（{@link TimerMutationInbox}）+ RocksDB
 *       冷层纯索引按需补窗：常态零 RocksDB 扫描，单分区可承载十万至百万级定时器且内存严格有界；
 *   <li>纯索引极简 {@code TRIGGER} 命令（仅携 {@code timerId}/{@code dueDate}），消除扫描期主表点查与 10x 日志放大；
 *   <li>有界在途流水线（默认 1024 / 唤醒水位 512）+ {@link #onTimerProcessed} 事件驱动即时续推，消除队首半双工串行与 20ms 盲轮询。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class TimerDueDateChecker implements SchedulerCheckerAware<ValueLifeCycle> {
  private static final Logger LOG = LoggerFactory.getLogger(TimerDueDateChecker.class);

  static final long MIN_RESCHEDULE_INTERVAL = Duration.ofMillis(1).toMillis();
  static final long CONFIRMATION_INTERVAL = Duration.ofMillis(40).toMillis();
  static final long IN_FLIGHT_FALLBACK_INTERVAL = Duration.ofMillis(200).toMillis();
  static final long SCAN_BUDGET = Duration.ofMillis(20).toMillis();

  /** 热窗内存容量上限（原始数组 + Agrona map 合计约 10MB/分区）；超出部分自动折叠回冷层按纯索引流式排空。 */
  static final int DEFAULT_HOT_CAPACITY = 262_144;

  static final int DEFAULT_REFILL_HIGH_WATER = 196_608;
  static final int DEFAULT_REFILL_LOW_WATER = 65_536;
  static final int DEFAULT_INBOX_CAPACITY = 65_536;
  static final long DEFAULT_HORIZON_MS = Duration.ofSeconds(60).toMillis();
  static final long DEFAULT_REFILL_LOOKAHEAD_MS = Duration.ofSeconds(5).toMillis();

  /** 有界在途流水线水位：低于 BoundedKeySet(100_000) 容量且足以覆盖 Raft flush 延迟。 */
  static final int DEFAULT_MAX_IN_FLIGHT_TIMERS = 1_024;

  static final int DEFAULT_RESUME_IN_FLIGHT_THRESHOLD = 512;

  /** 在途积压自适应攒批阈值：主引擎队列已有 >= 16 条定时器待处理时，将 1ms 细碎触发合并为 8ms 批写，空闲态仍为 0ms。 */
  private static final int BURST_COALESCE_IN_FLIGHT_THRESHOLD = 16;

  private static final long BURST_COALESCE_WINDOW_MS = 8L;

  private final ImmutableTimerEventRepository repositoryTimer;
  private final InstantSource clock;
  private final int refillHighWater;
  private final int refillLowWater;
  private final long horizonMs;
  private final long refillLookaheadMs;
  private final long coalesceWindowMs;
  private final int maxInFlightTimers;
  private final int resumeInFlightThreshold;

  private final HotTimerIndex hotIndex;
  private final TimerMutationInbox inbox;
  private final TimerEventRecord triggerCommand = new TimerEventRecord();
  private final TimerJob<ValueLifeCycle> executeJob = this::execute;

  private volatile boolean shouldRescheduleChecker;
  private volatile boolean needsReset;
  private volatile boolean throttledByInFlight;
  private volatile boolean startTimerGateOpen;
  private final AtomicLong heldStartTimerFloor = new AtomicLong(Long.MAX_VALUE);
  private volatile long coldFloorDueDate = Long.MIN_VALUE;
  private volatile RetargetableTimerHandle slotHandle;

  public TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer, final InstantSource clock) {
    this(repositoryTimer, clock, 0L, true);
  }

  public TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer,
      final InstantSource clock,
      final long coalesceWindowMs) {
    this(repositoryTimer, clock, coalesceWindowMs, true);
  }

  public TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer,
      final InstantSource clock,
      final long coalesceWindowMs,
      final boolean initialStartTimerGateOpen) {
    this(
        repositoryTimer,
        clock,
        DEFAULT_HOT_CAPACITY,
        DEFAULT_REFILL_HIGH_WATER,
        DEFAULT_REFILL_LOW_WATER,
        DEFAULT_INBOX_CAPACITY,
        DEFAULT_HORIZON_MS,
        DEFAULT_REFILL_LOOKAHEAD_MS,
        coalesceWindowMs,
        DEFAULT_MAX_IN_FLIGHT_TIMERS,
        DEFAULT_RESUME_IN_FLIGHT_THRESHOLD,
        initialStartTimerGateOpen);
  }

  TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer,
      final InstantSource clock,
      final int hotCapacity,
      final int refillHighWater,
      final int refillLowWater,
      final int inboxCapacity,
      final long horizonMs,
      final long refillLookaheadMs,
      final int maxInFlightTimers,
      final int resumeInFlightThreshold) {
    this(
        repositoryTimer,
        clock,
        hotCapacity,
        refillHighWater,
        refillLowWater,
        inboxCapacity,
        horizonMs,
        refillLookaheadMs,
        0L,
        maxInFlightTimers,
        resumeInFlightThreshold,
        true);
  }

  TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer,
      final InstantSource clock,
      final int hotCapacity,
      final int refillHighWater,
      final int refillLowWater,
      final int inboxCapacity,
      final long horizonMs,
      final long refillLookaheadMs,
      final long coalesceWindowMs,
      final int maxInFlightTimers,
      final int resumeInFlightThreshold) {
    this(
        repositoryTimer,
        clock,
        hotCapacity,
        refillHighWater,
        refillLowWater,
        inboxCapacity,
        horizonMs,
        refillLookaheadMs,
        coalesceWindowMs,
        maxInFlightTimers,
        resumeInFlightThreshold,
        true);
  }

  TimerDueDateChecker(
      final ImmutableTimerEventRepository repositoryTimer,
      final InstantSource clock,
      final int hotCapacity,
      final int refillHighWater,
      final int refillLowWater,
      final int inboxCapacity,
      final long horizonMs,
      final long refillLookaheadMs,
      final long coalesceWindowMs,
      final int maxInFlightTimers,
      final int resumeInFlightThreshold,
      final boolean initialStartTimerGateOpen) {
    if (coalesceWindowMs < 0L) {
      throw new IllegalArgumentException("coalesceWindowMs must be >= 0, got " + coalesceWindowMs);
    }
    this.repositoryTimer = repositoryTimer;
    this.clock = clock;
    this.refillHighWater = refillHighWater;
    this.refillLowWater = refillLowWater;
    this.horizonMs = horizonMs;
    this.refillLookaheadMs = refillLookaheadMs;
    this.coalesceWindowMs = coalesceWindowMs;
    this.maxInFlightTimers = maxInFlightTimers;
    this.resumeInFlightThreshold = resumeInFlightThreshold;
    this.startTimerGateOpen = initialStartTimerGateOpen;
    hotIndex = new HotTimerIndex(hotCapacity);
    inbox = new TimerMutationInbox(inboxCapacity);
  }

  /** 开始事件定时启动闸门是否已开启（1 分区默认开启，非 1 分区收到 {@code PARTITION_SYNC_READY} 后开启）。 */
  public boolean isStartTimerGateOpen() {
    return startTimerGateOpen;
  }

  /** 打开开始事件定时启动闸门：若关闸期间曾暂缓开始定时，将冷层水位拉回并立即唤醒补触发。 */
  public void openStartTimerGate() {
    if (startTimerGateOpen) {
      return;
    }
    startTimerGateOpen = true;
    final long held = heldStartTimerFloor.getAndSet(Long.MAX_VALUE);
    if (held != Long.MAX_VALUE) {
      inbox.recordColdFloor(held);
    }
    final RetargetableTimerHandle handle = slotHandle;
    if (shouldRescheduleChecker && handle != null) {
      handle.wakeNow();
    }
  }

  /** 主引擎提交新定时器后回调（Post-Commit Side Effect）。 */
  public void onTimerCreated(final long timerId, final long dueDate) {
    inbox.offerCreate(timerId, dueDate);
    if (shouldRescheduleChecker) {
      final RetargetableTimerHandle handle = slotHandle;
      if (handle != null) {
        final long now = clock.millis();
        // 远期超窗定时器只需在进入预加载窗口时唤醒；临近/逾期定时器按合并窗口唤醒
        final long wakeTarget =
            dueDate > now + horizonMs ? dueDate - refillLookaheadMs : coalescedWake(dueDate, now);
        handle.retargetEarlier(wakeTarget);
      }
    }
  }

  /** 主引擎取消定时器后回调（Post-Commit Side Effect）。 */
  public void onTimerCanceled(final long timerId) {
    inbox.offerCancel(timerId);
  }

  /**
   * 主引擎处理完一条 {@link TimerLifeCycle#TRIGGER} 命令并释放去重登记后回调（主引擎单线程）：
   *
   * <ul>
   *   <li>若批次事务回滚（{@code committed == false}），重新投入定时器并在确认间隔后重触发；
   *   <li>若处于在途流水线限流态且剩余在途数降至低水位，亚毫秒级唤醒调度车道续推。
   * </ul>
   */
  public void onTimerProcessed(
      final long timerId, final long dueDate, final boolean committed, final int remainingPending) {
    if (!committed) {
      onTriggerAborted(timerId, dueDate);
      return;
    }
    if (throttledByInFlight && remainingPending <= resumeInFlightThreshold) {
      throttledByInFlight = false;
      final RetargetableTimerHandle handle = slotHandle;
      if (shouldRescheduleChecker && handle != null) {
        handle.retargetEarlier(clock.millis());
      }
    }
  }

  /** 兼容旧调用点：仅知到期时间、无 {@code timerId} 时保守压低冷层水位并唤醒。 */
  public void scheduleTimer(final long dueDate) {
    schedule(dueDate);
  }

  /** 保守排程入口：压低冷层水位并提前唤醒（用于未知 {@code timerId} 的外部排程或 {@code -1} 强制重扫）。 */
  public void schedule(final long dueDate) {
    inbox.recordColdFloor(dueDate);
    if (!shouldRescheduleChecker) {
      return;
    }
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      if (dueDate < 0L) {
        handle.wakeNow();
      } else {
        handle.retargetEarlier(Math.max(dueDate, clock.millis() + MIN_RESCHEDULE_INTERVAL));
      }
    }
  }

  private void onTriggerAborted(final long timerId, final long dueDate) {
    inbox.offerCreate(timerId, dueDate);
    if (shouldRescheduleChecker) {
      final RetargetableTimerHandle handle = slotHandle;
      if (handle != null) {
        handle.retargetEarlier(clock.millis() + CONFIRMATION_INTERVAL);
      }
    }
  }

  @Override
  public void onRecovered(final SchedulerContext<ValueLifeCycle> context) {
    final RetargetableTimerHandle old = slotHandle;
    if (old != null) {
      old.cancel();
    }
    slotHandle = context.scheduler().createRetargetable(executeJob, MIN_RESCHEDULE_INTERVAL);
    shouldRescheduleChecker = true;
    needsReset = true;
    throttledByInFlight = false;
    slotHandle.wakeNow();
    LOG.debug("TimerDueDateChecker recovered");
  }

  @Override
  public void onClose() {
    stopScheduling();
  }

  @Override
  public void onFailed() {
    stopScheduling();
  }

  @Override
  public void onPaused() {
    shouldRescheduleChecker = false;
    throttledByInFlight = false;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.disarm();
    }
  }

  @Override
  public void onResumed() {
    shouldRescheduleChecker = true;
    needsReset = true;
    throttledByInFlight = false;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.wakeNow();
    }
  }

  @Override
  public void rearm() {
    needsReset = true;
    throttledByInFlight = false;
    final RetargetableTimerHandle handle = slotHandle;
    if (shouldRescheduleChecker && handle != null) {
      handle.wakeNow();
    }
  }

  private void stopScheduling() {
    shouldRescheduleChecker = false;
    throttledByInFlight = false;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.cancel();
    }
  }

  CommandBatch execute(final CommandCollector<ValueLifeCycle> output) {
    if (!shouldRescheduleChecker) {
      return output.build();
    }

    final long now = clock.millis();
    final long yieldAfter = now + SCAN_BUDGET;
    boolean stoppedByAppend = false;
    boolean throttled = false;
    boolean yielded = false;
    int emitted = 0;
    long minBatchDueDate = Long.MAX_VALUE;

    try {
      // 1. 恢复/重建/恢复服务时清空内存热窗，严格以持久化 RocksDB 为真相源重建
      if (needsReset) {
        needsReset = false;
        hotIndex.clear();
        inbox.clear();
        heldStartTimerFloor.set(Long.MAX_VALUE);
        coldFloorDueDate = Long.MIN_VALUE;
      }

      // 2. 批量排空主引擎无锁 SPSC 变更环
      final long overflowFloor =
          inbox.drain(
              new TimerMutationInbox.MutationConsumer() {
                @Override
                public void onCreate(final long timerId, final long dueDate) {
                  if (dueDate <= now + horizonMs
                      && dueDate < coldFloorDueDate
                      && !hotIndex.isFull()) {
                    hotIndex.add(dueDate, timerId);
                  } else if (dueDate < coldFloorDueDate) {
                    coldFloorDueDate = dueDate;
                  }
                }

                @Override
                public void onCancel(final long timerId) {
                  hotIndex.remove(timerId);
                }
              });
      if (overflowFloor < coldFloorDueDate) {
        coldFloorDueDate = overflowFloor;
      }
      // Dekker 双向复检：若开闸线程在车道线程读取关闸后置位，拉回滞留的 heldStartTimerFloor 防止开始定时器永久丢失
      if (startTimerGateOpen) {
        final long strayHeld = heldStartTimerFloor.getAndSet(Long.MAX_VALUE);
        if (strayHeld < coldFloorDueDate) {
          coldFloorDueDate = strayHeld;
        }
      }

      // 3. 仅当冷层水位落入热窗地平线内、热窗低于高水位、且接近到期或低于低水位时才做纯索引补窗（常态零 RocksDB 读）
      if (coldFloorDueDate != Long.MAX_VALUE
          && coldFloorDueDate <= now + horizonMs
          && hotIndex.size() < refillHighWater
          && (coldFloorDueDate <= now + refillLookaheadMs || hotIndex.size() < refillLowWater)) {
        refillFromColdTier(now, output);
      }

      // 4. 有界在途流水线：交替消费 min(hotIndex.peek, coldFloorDueDate <= now)
      int knownInFlight = output.pendingCount(TimerLifeCycle.TRIGGER);
      while (true) {
        if (knownInFlight >= maxInFlightTimers) {
          throttled = true;
          break;
        }
        if (emitted > 0 && clock.millis() >= yieldAfter) {
          yielded = true;
          break;
        }
        final boolean coldDue = coldFloorDueDate <= now;
        final boolean hotDue = !hotIndex.isEmpty() && hotIndex.peekDueDate() <= now;
        if (!coldDue && !hotDue) {
          break;
        }
        // 当冷层也已到期且更早（例如堆满溢出的百万突发），优先纯索引直排冷层防止饥饿
        if (coldDue && (!hotDue || coldFloorDueDate <= hotIndex.peekDueDate())) {
          final ColdDrainResult coldResult =
              drainOverdueCold(now, yieldAfter, knownInFlight, emitted, output);
          emitted += coldResult.emitted();
          knownInFlight += coldResult.emitted();
          if (coldResult.minBatchDueDate() < minBatchDueDate) {
            minBatchDueDate = coldResult.minBatchDueDate();
          }
          if (coldResult.stoppedByAppend()) {
            stoppedByAppend = true;
            break;
          }
          if (coldResult.throttled()) {
            throttled = true;
            break;
          }
          if (coldResult.yielded()) {
            yielded = true;
            break;
          }
          continue;
        }

        final long dueDate = hotIndex.peekDueDate();
        final long timerId = hotIndex.peekTimerId();
        if (!startTimerGateOpen && repositoryTimer.isStartTimer(timerId)) {
          heldStartTimerFloor.accumulateAndGet(dueDate, Math::min);
          if (!startTimerGateOpen) {
            hotIndex.popMin();
            continue;
          }
          heldStartTimerFloor.set(Long.MAX_VALUE);
        }
        if (output.isPending(TimerLifeCycle.TRIGGER, timerId)) {
          // 已在途：出堆避免重复提交；若最终回滚由 onTriggerAborted 重新投入
          hotIndex.popMin();
          continue;
        }
        if (!appendMinimalTrigger(output, timerId, dueDate)) {
          stoppedByAppend = true;
          break;
        }
        hotIndex.popMin();
        emitted++;
        knownInFlight++;
        if (dueDate < minBatchDueDate) {
          minBatchDueDate = dueDate;
        }
      }
    } catch (final RuntimeException e) {
      LOG.error("Timer due-date check failed; failing the scheduling lane so it is rebuilt", e);
      final ActorControl lane = ActorControl.current();
      if (lane != null) {
        lane.fail(e);
      }
      throw e;
    }

    final CommandBatch batch = output.build();
    if (!batch.isEmpty() && minBatchDueDate != Long.MAX_VALUE) {
      final long rollbackFloor = minBatchDueDate;
      output.onRollback(() -> {
        inbox.recordColdFloor(rollbackFloor);
        final RetargetableTimerHandle handle = slotHandle;
        if (shouldRescheduleChecker && handle != null) {
          handle.retargetEarlier(clock.millis() + CONFIRMATION_INTERVAL);
        }
      });
    }

    // 5. Dekker 双向复检：设置限流标志后再查一次在途水位，消除与主引擎释放通知之间的丢失唤醒窗口
    long nextWake = Long.MAX_VALUE;
    if (throttled) {
      throttledByInFlight = true;
      if (output.pendingCount(TimerLifeCycle.TRIGGER) <= resumeInFlightThreshold) {
        throttledByInFlight = false;
        nextWake = now + MIN_RESCHEDULE_INTERVAL;
      } else {
        nextWake = now + IN_FLIGHT_FALLBACK_INTERVAL;
      }
    } else {
      throttledByInFlight = false;
      if (stoppedByAppend) {
        nextWake = now + CONFIRMATION_INTERVAL;
      } else if (yielded) {
        nextWake = now + MIN_RESCHEDULE_INTERVAL;
      } else {
        final int currentInFlight = output.pendingCount(TimerLifeCycle.TRIGGER);
        if (!hotIndex.isEmpty()) {
          final long hotWake = coalescedWake(hotIndex.peekDueDate(), now, currentInFlight);
          nextWake = Math.min(nextWake, hotWake);
        }
        if (coldFloorDueDate != Long.MAX_VALUE) {
          final long coldWake =
              coldFloorDueDate <= now
                  ? now + MIN_RESCHEDULE_INTERVAL
                  : (coldFloorDueDate - now <= refillLookaheadMs
                      ? coalescedWake(coldFloorDueDate, now, currentInFlight)
                      : coldFloorDueDate - refillLookaheadMs);
          nextWake = Math.min(nextWake, coldWake);
        }
        if (!batch.isEmpty() && nextWake == Long.MAX_VALUE) {
          nextWake = now + CONFIRMATION_INTERVAL;
        }
      }
    }

    final RetargetableTimerHandle handle = slotHandle;
    if (shouldRescheduleChecker && handle != null) {
      handle.retarget(nextWake);
    }
    return batch;
  }

  /**
   * 从冷层纯索引按序预加载近窗定时器到 {@link #hotIndex}（零主表点查、零反序列化）。
   *
   * <p>遇到已在途（{@code isPending}）的条目直接跳过且不回拉 {@code coldFloorDueDate}：避免全在途时在冷层原地空转活锁；
   * 若在途批次最终追加失败或事务回滚，分别由 {@code onRollback} 与 {@code onTriggerAborted} 负责重新压回冷层/热窗。
   */
  private void refillFromColdTier(final long now, final CommandCollector<ValueLifeCycle> output) {
    final long start = coldFloorDueDate < 0L ? -1L : coldFloorDueDate;
    final long upperBound = now + horizonMs;
    final long nextCold =
        repositoryTimer.scanDueDateIndex(
            upperBound,
            start,
            (dueDate, timerId) -> {
              if (hotIndex.size() >= refillHighWater) {
                return false;
              }
              if (output.isPending(TimerLifeCycle.TRIGGER, timerId)) {
                return true;
              }
              if (!startTimerGateOpen && dueDate <= now && repositoryTimer.isStartTimer(timerId)) {
                heldStartTimerFloor.accumulateAndGet(dueDate, Math::min);
                if (!startTimerGateOpen) {
                  return true;
                }
                heldStartTimerFloor.set(Long.MAX_VALUE);
              }
              return hotIndex.add(dueDate, timerId) || hotIndex.contains(timerId);
            });
    coldFloorDueDate = nextCold < 0L ? Long.MAX_VALUE : nextCold;
  }

  /**
   * 热窗满容或冷层更早逾期时的纯索引直排通道：按顺序消费到期条目，绝不因未来热窗定时器饥饿。
   *
   * <p>跳过已在途条目时同样不回拉 {@code coldFloorDueDate}（见 {@link #refillFromColdTier}），保证单轮扫描结束后冷层水位严格越过
   * {@code now} 或因在途上限/append 停止/时间预算退出。
   */
  private ColdDrainResult drainOverdueCold(
      final long now,
      final long yieldAfter,
      final int initialInFlight,
      final int initialEmitted,
      final CommandCollector<ValueLifeCycle> output) {
    final long start = coldFloorDueDate < 0L ? -1L : coldFloorDueDate;
    final int[] emitted = {0};
    final boolean[] stoppedByAppend = {false};
    final boolean[] throttled = {false};
    final boolean[] yielded = {false};
    final long[] minBatchDue = {Long.MAX_VALUE};

    final long nextCold =
        repositoryTimer.scanDueDateIndex(
            now,
            start,
            (dueDate, timerId) -> {
              if (initialInFlight + emitted[0] >= maxInFlightTimers) {
                throttled[0] = true;
                return false;
              }
              if (initialEmitted + emitted[0] > 0 && clock.millis() >= yieldAfter) {
                yielded[0] = true;
                return false;
              }
              if (output.isPending(TimerLifeCycle.TRIGGER, timerId)) {
                return true;
              }
              if (!startTimerGateOpen && repositoryTimer.isStartTimer(timerId)) {
                heldStartTimerFloor.accumulateAndGet(dueDate, Math::min);
                if (!startTimerGateOpen) {
                  return true;
                }
                heldStartTimerFloor.set(Long.MAX_VALUE);
              }
              if (!appendMinimalTrigger(output, timerId, dueDate)) {
                stoppedByAppend[0] = true;
                return false;
              }
              hotIndex.remove(timerId);
              emitted[0]++;
              if (dueDate < minBatchDue[0]) {
                minBatchDue[0] = dueDate;
              }
              return true;
            });

    coldFloorDueDate = nextCold < 0L ? Long.MAX_VALUE : nextCold;
    return new ColdDrainResult(
        emitted[0], minBatchDue[0], stoppedByAppend[0], throttled[0], yielded[0]);
  }

  private long coalescedWake(final long dueDate, final long now) {
    return coalescedWake(dueDate, now, 0);
  }

  private long coalescedWake(final long dueDate, final long now, final int currentInFlight) {
    final long effectiveWindow =
        coalesceWindowMs > 0L
            ? coalesceWindowMs
            : (currentInFlight >= BURST_COALESCE_IN_FLIGHT_THRESHOLD
                ? BURST_COALESCE_WINDOW_MS
                : 0L);
    final long target =
        dueDate > Long.MAX_VALUE - effectiveWindow ? Long.MAX_VALUE : dueDate + effectiveWindow;
    return Math.max(target, now + Math.max(MIN_RESCHEDULE_INTERVAL, effectiveWindow));
  }

  /**
   * 仅序列化极简触发命令（{@code timerId} + {@code dueDate} + 空 {@code processDefinitionKey}），体积较整条 Record 缩减
   * ~8-10x。
   */
  private boolean appendMinimalTrigger(
      final CommandCollector<ValueLifeCycle> output, final long timerId, final long dueDate) {
    triggerCommand.reset();
    triggerCommand.setTimerId(timerId).setDueDate(dueDate).setProcessDefinitionKey("");
    return output.appendCommand(timerId, TimerLifeCycle.TRIGGER, triggerCommand);
  }

  int hotSize() {
    return hotIndex.size();
  }

  long coldFloorDueDate() {
    return coldFloorDueDate;
  }

  boolean isThrottledByInFlight() {
    return throttledByInFlight;
  }

  private record ColdDrainResult(
      int emitted,
      long minBatchDueDate,
      boolean stoppedByAppend,
      boolean throttled,
      boolean yielded) {}
}
