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
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.AbstractDistributeParallelProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 并行分发 ACK 命令处理器：出队推进水位、非 {@code catchUpOnly} 摘除阶段一屏障，并立即流水续推该分区下一条队首； 若处于同步态且队空水位齐平，立即发送 {@code
 * PARTITION_SYNC_READY}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelAckProcessor extends AbstractDistributeParallelProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(DistributeParallelAckProcessor.class);
  final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelAckProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    distribute = repository.distributeParallelRepository();
    distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final int fromPartitionId = value.getCurrentDistributeIndex();
    final long distSeq = value.getDistSeq();
    final boolean catchUpOnly = value.isCatchUpOnly();
    final long distributeId = value.getDistributeId();

    final DistributeParallelRecord distributeRecord = distribute.getDistribute(record.getKey());
    final boolean canAdvanceBarrier =
        !catchUpOnly
            && distributeRecord != null
            && distributeRecord.getLifeCycle()
                != DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED
            && distribute.haveDistributeAck(record.getKey());
    final boolean hasQueuedEntry =
        distSeq > 0L && distribute.hasQueueEntry(fromPartitionId, distSeq);
    if (!canAdvanceBarrier && !hasQueuedEntry) {
      return;
    }

    final ManagedPartitionState managedBefore = distribute.getManagedPartition(fromPartitionId);
    final boolean wasSyncing = managedBefore != null && managedBefore.syncing();

    final DistributeParallelRecord ackEvent =
        distributeRecord != null ? distributeRecord : new DistributeParallelRecord();
    ackEvent
        .setDistributeId(distributeId)
        .setCurrentDistributeIndex(fromPartitionId)
        .setDistSeq(distSeq)
        .setCatchUpOnly(catchUpOnly);

    LOG.debug(
        "distributeAckProcessor fromPartition={}, distSeq={}, catchUpOnly={}",
        fromPartitionId,
        distSeq,
        catchUpOnly);
    writer.addEvent(
        distributeId,
        DistributeParallelLifeCycle.DISTRIBUTE_ACKED,
        record.getRequestId(),
        ackEvent);

    // 仅非 catchUpOnly 且阶段一全部确认时推进阶段二或完结
    if (canAdvanceBarrier && !distribute.haveDistributeAck(distributeId)) {
      if (distributeRecord.isHaveFollowUp()) {
        writer.addCommand(
            distributeRecord.getDistributeId(),
            DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START,
            record.getRequestId(),
            distributeRecord);
      } else {
        writer.addCommand(
            distributeRecord.getDistributeId(),
            DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE,
            record.getRequestId(),
            distributeRecord);
      }
    }

    // 流水线续推该分区的下一条队首；队空且此前在同步态则通知 SYNC_READY
    if (distSeq > 0L) {
      final QueueHead nextHead = distribute.getPartitionQueueHead(fromPartitionId);
      if (nextHead != null) {
        final DistributeParallelRecord nextLog = distribute.getLogEntry(nextHead.distSeq());
        if (nextLog == null) {
          throw new IllegalStateException(
              "DISTRIBUTE_LOG missing required distSeq="
                  + nextHead.distSeq()
                  + " while pipelining partition="
                  + fromPartitionId);
        }
        distributeParallelBehavior.pushQueueHead(fromPartitionId, nextLog, nextHead.catchUpOnly());
      } else if (wasSyncing) {
        final long latest = distribute.getLatestDistSeq();
        final ManagedPartitionState managedAfter = distribute.getManagedPartition(fromPartitionId);
        // awaitingScaleUp=true 期间严禁提前开闸：等待 JOIN 完成后的 PARTITION_SCALE_UP 正式转正
        if (managedAfter != null
            && !managedAfter.awaitingScaleUp()
            && managedAfter.ackedDistSeq() >= latest) {
          distributeParallelBehavior.sendSyncReady(fromPartitionId, latest);
          writer.addSideEffect(
              () -> {
                writer.notifyPartitionScaleUpCompleted(fromPartitionId);
                return true;
              });
        }
      }
      writer.triggerDistributeLogGc();
    }
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.DISTRIBUTE_ACK;
  }
}
