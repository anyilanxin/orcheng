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
package com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.AbstractPartitionLifecycleProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区启动/空洞同步检查命令处理器（{@code PARTITION_SYNC_CHECK}）：防僵尸复活（{@code managed == null} 忽略）、
 * 扩容等待态暂缓（{@code awaitingScaleUp == true} 等 {@code PARTITION_SCALE_UP}）、对已转正分区单调核验缺口并补队推送；
 * 队空且水位齐平时回告 {@code PARTITION_SYNC_READY}。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class PartitionSyncCheckProcessor extends AbstractPartitionLifecycleProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionSyncCheckProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public PartitionSyncCheckProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<PartitionLifecycleRecord> record) {
    final PartitionLifecycleRecord value = record.getValue();
    final int targetPartitionId = value.getPartitionId();
    final long localWm = value.getLastAppliedDistSeq();
    final long latest = distribute.getLatestDistSeq();
    final ManagedPartitionState managed = distribute.getManagedPartition(targetPartitionId);
    if (managed == null) {
      // 防僵尸复活：已缩容删除或未经调度中心登记的分区严禁通过 SYNC_CHECK 重新写入受管台账或收到 SYNC_READY
      LOG.warn(
          "Ignoring PARTITION_SYNC_CHECK from unmanaged/removed partition={} (localWm={})",
          targetPartitionId,
          localWm);
      return;
    }
    if (managed.awaitingScaleUp()) {
      // 尚处于扩容引导/JOIN 等待期：等待调度计划执行 PARTITION_SCALE_UP 携引导快照水位正式转正，严禁提前开闸
      LOG.debug(
          "Deferring PARTITION_SYNC_CHECK from awaiting-scale-up partition={} (localWm={}) until"
              + " PARTITION_SCALE_UP",
          targetPartitionId,
          localWm);
      return;
    }
    // 单调不回退：已记录的 ackedDistSeq 反映目标分区已提交水位，避免迟到旧 SYNC_CHECK 回滚并命中已 GC 区间
    final long effectiveWm = Math.max(localWm, managed.ackedDistSeq());

    if (effectiveWm < latest) {
      // 同步裁低前预收集阶段一将归零的在途分发并一并推进，防止队列删空后分发永久卡死
      final var toAdvance =
          PartitionScaleUpProcessor.collectDistributionsToAdvance(
              distribute, targetPartitionId, effectiveWm);
      final PartitionLifecycleRecord syncEvent =
          new PartitionLifecycleRecord()
              .setPartitionId(targetPartitionId)
              .setLastAppliedDistSeq(effectiveWm)
              .setLifeCycle(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP);
      writer.addEvent(
          targetPartitionId,
          PartitionLifecycleLifeCycle.PARTITION_SCALED_UP,
          record.getRequestId(),
          syncEvent);
      PartitionScaleUpProcessor.emitDistributionsToAdvance(
          writer, record.getRequestId(), toAdvance);
    }

    final QueueHead head = distribute.getPartitionQueueHead(targetPartitionId);
    if (head != null) {
      LOG.debug(
          "Sync check for partition={} pushing head distSeq={} (latest={})",
          targetPartitionId,
          head.distSeq(),
          latest);
      final DistributeParallelRecord logEntry = distribute.getLogEntry(head.distSeq());
      if (logEntry == null) {
        throw new IllegalStateException(
            "DISTRIBUTE_LOG missing required distSeq="
                + head.distSeq()
                + " during sync check of partition="
                + targetPartitionId);
      }
      distributeParallelBehavior.pushQueueHead(targetPartitionId, logEntry, head.catchUpOnly());
    } else if (effectiveWm >= latest) {
      LOG.debug("Sync check ready for partition={} at latestDistSeq={}", targetPartitionId, latest);
      distributeParallelBehavior.sendSyncReady(targetPartitionId, latest);
      writer.addSideEffect(
          () -> {
            writer.notifyPartitionScaleUpCompleted(targetPartitionId);
            return true;
          });
    }
  }

  @Override
  public PartitionLifecycleLifeCycle valueLifeCycle() {
    return PartitionLifecycleLifeCycle.PARTITION_SYNC_CHECK;
  }
}
