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

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerCheckerAware;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler.RetargetableTimerHandle;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed.DelayedRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedLifeCycle;
import com.anyilanxin.orcheng.store.admin.modules.delayed.DelayedStore;
import java.time.Duration;
import java.time.InstantSource;
import java.util.function.Function;
import org.slf4j.Logger;

/**
 * 延迟事件检查器：与 {@code TimerDueDateChecker} 对齐使用单槽 {@link RetargetableTimerHandle} 与队首完成事件驱动唤醒。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DelayedDelayChecker implements SchedulerCheckerAware<AdminValueLifeCycle> {
  private static final Logger LOG = ClusterDispatchLoggers.CLUSTER_DISPATCH;
  private static final long NO_BLOCKED_ID = -1L;

  /** 最小重排间隔：到期时间已过或临近时，下一次执行至少推后这么久，也是“已有排程是否晚于需要”的判定精度。 */
  private static final long MIN_RESCHEDULE_INTERVAL = Duration.ofMillis(1).toMillis();

  /** 一轮扫描触发过命令、且已扫完全部到期延迟记录时的确认扫描延迟。 */
  private static final long CONFIRMATION_INTERVAL = Duration.ofMillis(40).toMillis();

  /** 队首已在途时的保底退避间隔：正常情况下由 {@link #onDelayedProcessed} 亚毫秒级即时唤醒。 */
  private static final long IN_FLIGHT_FALLBACK_INTERVAL = Duration.ofMillis(200).toMillis();

  /** 单轮扫描的时间预算：超过即让出车道，没扫完的到期延迟记录按最小重排间隔续扫。 */
  private static final long SCAN_BUDGET = Duration.ofMillis(20).toMillis();

  private final Function<CommandCollector<AdminValueLifeCycle>, ScanResult> visitor;
  private final InstantSource clock;
  private final TimerJob<AdminValueLifeCycle> executeJob = this::execute;

  private volatile boolean shouldRescheduleChecker;
  private volatile long blockedOnDelayedId = NO_BLOCKED_ID;
  private volatile RetargetableTimerHandle slotHandle;

  public DelayedDelayChecker(final DelayedStore repositoryDelayed, final InstantSource clock) {
    visitor = new TriggerTimersSideEffect(repositoryDelayed, clock, true);
    this.clock = clock;
  }

  public void scheduleTimer(final long dueDate) {
    schedule(dueDate);
  }

  /**
   * 排程 checker 的下一次执行：基于单槽 {@link RetargetableTimerHandle} 原位提前唤醒（零对象分配、无 cancel 墓碑）。
   *
   * @param dueDate 下一次执行的到期时间
   */
  public void schedule(final long dueDate) {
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

  /** 主处理 actor 释放一条延迟命令在途登记后回调：命中阻塞队首时立即唤醒补扫。 */
  public void onDelayedProcessed(final long delayedId) {
    final long blocked = blockedOnDelayedId;
    if (blocked != NO_BLOCKED_ID && blocked == delayedId) {
      blockedOnDelayedId = NO_BLOCKED_ID;
      final RetargetableTimerHandle handle = slotHandle;
      if (shouldRescheduleChecker && handle != null) {
        handle.retargetEarlier(clock.millis());
      }
    }
  }

  @Override
  public void onRecovered(final SchedulerContext<AdminValueLifeCycle> context) {
    final RetargetableTimerHandle old = slotHandle;
    if (old != null) {
      old.cancel();
    }
    slotHandle = context.scheduler().createRetargetable(executeJob, MIN_RESCHEDULE_INTERVAL);
    shouldRescheduleChecker = true;
    blockedOnDelayedId = NO_BLOCKED_ID;
    slotHandle.wakeNow();
    LOG.debug("DelayedDelayChecker recovered");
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
    blockedOnDelayedId = NO_BLOCKED_ID;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.disarm();
    }
  }

  @Override
  public void onResumed() {
    shouldRescheduleChecker = true;
    blockedOnDelayedId = NO_BLOCKED_ID;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.wakeNow();
    }
  }

  @Override
  public void rearm() {
    blockedOnDelayedId = NO_BLOCKED_ID;
    final RetargetableTimerHandle handle = slotHandle;
    if (shouldRescheduleChecker && handle != null) {
      handle.wakeNow();
    }
  }

  private void stopScheduling() {
    shouldRescheduleChecker = false;
    blockedOnDelayedId = NO_BLOCKED_ID;
    final RetargetableTimerHandle handle = slotHandle;
    if (handle != null) {
      handle.cancel();
    }
  }

  CommandBatch execute(final CommandCollector<AdminValueLifeCycle> output) {
    if (!shouldRescheduleChecker) {
      return output.build();
    }

    final ScanResult scanResult;
    try {
      scanResult = visitor.apply(output);
    } catch (final RuntimeException e) {
      LOG.error("Delayed delay check failed; failing the scheduling lane so it is rebuilt", e);
      final ActorControl lane = ActorControl.current();
      if (lane != null) {
        lane.fail(e);
      }
      throw e;
    }

    final CommandBatch batch = output.build();
    final long nextDueDate = scanResult.nextDueDate();
    final long now = clock.millis();
    long nextWake = Long.MAX_VALUE;
    if (nextDueDate > 0) {
      if (scanResult.blockedOnDelayedId() != NO_BLOCKED_ID) {
        blockedOnDelayedId = scanResult.blockedOnDelayedId();
        // Dekker 双向复检：设置阻塞 id 后若已不再在途，立刻续扫防丢失唤醒
        if (!output.isPending(DelayedLifeCycle.TRIGGER, scanResult.blockedOnDelayedId())) {
          blockedOnDelayedId = NO_BLOCKED_ID;
          nextWake = now + MIN_RESCHEDULE_INTERVAL;
        } else {
          nextWake = Math.max(nextDueDate, now + IN_FLIGHT_FALLBACK_INTERVAL);
        }
      } else {
        blockedOnDelayedId = NO_BLOCKED_ID;
        nextWake = Math.max(nextDueDate, now + MIN_RESCHEDULE_INTERVAL);
      }
    } else {
      blockedOnDelayedId = NO_BLOCKED_ID;
      if (!batch.isEmpty()) {
        nextWake = now + CONFIRMATION_INTERVAL;
      }
    }

    final RetargetableTimerHandle handle = slotHandle;
    if (shouldRescheduleChecker && handle != null) {
      handle.retarget(nextWake);
    }
    return batch;
  }

  protected record ScanResult(long nextDueDate, long blockedOnDelayedId) {}

  protected static final class TriggerTimersSideEffect
      implements Function<CommandCollector<AdminValueLifeCycle>, ScanResult> {

    private final InstantSource clock;
    private final DelayedStore repositoryDelayed;
    private final boolean yieldControl;

    public TriggerTimersSideEffect(
        final DelayedStore repositoryDelayed,
        final InstantSource clock,
        final boolean yieldControl) {
      this.repositoryDelayed = repositoryDelayed;
      this.clock = clock;
      this.yieldControl = yieldControl;
    }

    @Override
    public ScanResult apply(final CommandCollector<AdminValueLifeCycle> output) {
      final long now = clock.millis();
      final long yieldAfter = now + SCAN_BUDGET;
      final long[] blockedId = {NO_BLOCKED_ID};
      final var delegate = new WriteTriggerTimerCommandVisitor(output, blockedId);
      final DelayedStore.DispatchDelayVisitor delayVisitor =
          yieldControl ? new YieldingDecorator(clock, yieldAfter, delegate) : delegate;
      final long nextDueDate = repositoryDelayed.processDelayBefore(now, delayVisitor);
      return new ScanResult(nextDueDate, blockedId[0]);
    }
  }

  protected static final class WriteTriggerTimerCommandVisitor
      implements DelayedStore.DispatchDelayVisitor {
    private final CommandCollector<AdminValueLifeCycle> output;
    private final long[] blockedId;

    public WriteTriggerTimerCommandVisitor(
        final CommandCollector<AdminValueLifeCycle> output, final long[] blockedId) {
      this.output = output;
      this.blockedId = blockedId;
    }

    @Override
    public boolean visit(final DelayedRecord planRecord) {
      if (output.isPending(DelayedLifeCycle.TRIGGER, planRecord.getDelayedId())) {
        blockedId[0] = planRecord.getDelayedId();
        return false;
      }
      return output.appendCommand(planRecord.getDelayedId(), DelayedLifeCycle.TRIGGER, planRecord);
    }
  }

  protected static final class YieldingDecorator implements DelayedStore.DispatchDelayVisitor {

    private final DelayedStore.DispatchDelayVisitor delegate;
    private final InstantSource clock;
    private final long giveYieldAfter;
    private boolean visited;

    public YieldingDecorator(
        final InstantSource clock,
        final long giveYieldAfter,
        final DelayedStore.DispatchDelayVisitor delegate) {
      this.delegate = delegate;
      this.clock = clock;
      this.giveYieldAfter = giveYieldAfter;
    }

    @Override
    public boolean visit(final DelayedRecord planRecord) {
      if (visited && clock.millis() >= giveYieldAfter) {
        return false;
      }
      visited = true;
      return delegate.visit(planRecord);
    }
  }
}
