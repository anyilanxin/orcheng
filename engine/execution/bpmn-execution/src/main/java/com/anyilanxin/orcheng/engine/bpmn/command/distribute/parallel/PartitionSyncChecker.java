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

import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerCheckerAware;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler;
import com.anyilanxin.orcheng.engine.bpmn.InterPartitionCommandSender;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import java.time.Duration;

/**
 * 非 1 分区启动同步检查器：恢复后立即并按 2s 周期向 1 分区发送 {@code PARTITION_SYNC_CHECK}， 直至 {@link
 * TimerDueDateChecker#isStartTimerGateOpen()} 开闸后自动停止轮询（零稳态开销）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionSyncChecker implements SchedulerCheckerAware<ValueLifeCycle> {
  public static final Duration SYNC_CHECK_INTERVAL = Duration.ofSeconds(2);

  private final int selfPartitionId;
  private final ImmutableDistributeParallelRepository distribute;
  private final InterPartitionCommandSender commandSender;
  private final TimerDueDateChecker timerChecker;

  private volatile boolean running;
  private volatile boolean paused;
  private volatile TimerScheduler.TimerHandle checkHandle;
  private volatile SchedulerContext<ValueLifeCycle> schedulerContext;

  public PartitionSyncChecker(
      final int selfPartitionId,
      final ImmutableDistributeParallelRepository distribute,
      final InterPartitionCommandSender commandSender,
      final TimerDueDateChecker timerChecker) {
    this.selfPartitionId = selfPartitionId;
    this.distribute = distribute;
    this.commandSender = commandSender;
    this.timerChecker = timerChecker;
  }

  @Override
  public void onRecovered(final SchedulerContext<ValueLifeCycle> context) {
    schedulerContext = context;
    if (timerChecker.isStartTimerGateOpen()) {
      stop();
      return;
    }
    running = true;
    sendSyncCheckNow();
    checkHandle = context.scheduler().scheduleEvery(SYNC_CHECK_INTERVAL, new SyncCheckJob());
  }

  @Override
  public void onClose() {
    stop();
  }

  @Override
  public void onFailed() {
    stop();
  }

  @Override
  public void onPaused() {
    paused = true;
    stop();
  }

  @Override
  public void onResumed() {
    paused = false;
    final SchedulerContext<ValueLifeCycle> context = schedulerContext;
    if (context != null && !timerChecker.isStartTimerGateOpen()) {
      stop();
      onRecovered(context);
    }
  }

  @Override
  public void rearm() {
    final SchedulerContext<ValueLifeCycle> context = schedulerContext;
    if (!paused && context != null && !timerChecker.isStartTimerGateOpen()) {
      stop();
      onRecovered(context);
    }
  }

  /** 收到 {@code PARTITION_SYNC_READY} 开闸后主动停止周期探测。 */
  public void stop() {
    running = false;
    final TimerScheduler.TimerHandle handle = checkHandle;
    if (handle != null) {
      handle.cancel();
      checkHandle = null;
    }
  }

  private void sendSyncCheckNow() {
    final long localWm = distribute.getLastAppliedDistSeq();
    final int p1ShardId = commandSender.getPartitionShardId(Protocol.DEPLOYMENT_PARTITION);
    final PartitionLifecycleRecord req =
        new PartitionLifecycleRecord()
            .setPartitionId(selfPartitionId)
            .setLastAppliedDistSeq(localWm);
    commandSender.sendCommand(p1ShardId, PartitionLifecycleLifeCycle.PARTITION_SYNC_CHECK, req);
  }

  private final class SyncCheckJob implements TimerJob<ValueLifeCycle> {
    @Override
    public CommandBatch run(final CommandCollector<ValueLifeCycle> output) {
      if (!running || timerChecker.isStartTimerGateOpen()) {
        stop();
        return output.build();
      }
      sendSyncCheckNow();
      return output.build();
    }
  }
}
