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
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import java.util.ArrayList;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区扩容裁低推高命令处理器（响应 {@code PARTITION_SCALE_UP}）：
 *
 * <ol>
 *   <li>事务写事件前预收集因裁低 {@code <= effectiveAcked} 而阶段一归零的在途分发快照；
 *   <li>写入 {@code PARTITION_SCALED_UP}（原子删冗余、补缺口、推进水位并清 {@code awaitingScaleUp=false}）；
 *   <li>对归零分发逐条推进 {@code DISTRIBUTE_AFTER_START / DISTRIBUTE_COMPLETE}；
 *   <li>队非空立即推队首（情况 2）；队空触发安全 GC 并回发 {@code PARTITION_SYNC_READY}（情况 1）。
 * </ol>
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class PartitionScaleUpProcessor extends AbstractPartitionLifecycleProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionScaleUpProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public PartitionScaleUpProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<PartitionLifecycleRecord> record) {
    final PartitionLifecycleRecord value = record.getValue();
    final int targetPartitionId = value.getPartitionId();
    final long snapDistSeq = value.getLastAppliedDistSeq();
    final long latest = distribute.getLatestDistSeq();
    final ManagedPartitionState existing = distribute.getManagedPartition(targetPartitionId);
    // 一律单调取较大值：JOIN 期间若已有提前到达的 DISTRIBUTE_ACK 推进水位，绝不被旧快照水位回滚
    final long effectiveAcked =
        existing != null
            ? Math.max(existing.ackedDistSeq(), Math.max(0L, snapDistSeq))
            : Math.max(0L, snapDistSeq);

    // 写事件前预收集因裁低冗余队列项而解除阶段一屏障的在途分发记录快照
    final List<DistributeParallelRecord> toAdvance =
        collectDistributionsToAdvance(distribute, targetPartitionId, effectiveAcked);

    LOG.info(
        "Scaling up distribution for partition={} from snapDistSeq={} (effectiveAcked={}) to"
            + " latestDistSeq={}",
        targetPartitionId,
        snapDistSeq,
        effectiveAcked,
        latest);
    final PartitionLifecycleRecord eventRecord =
        new PartitionLifecycleRecord()
            .setPartitionId(targetPartitionId)
            .setLastAppliedDistSeq(effectiveAcked)
            .setLifeCycle(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP);
    writer.addEvent(
        targetPartitionId,
        PartitionLifecycleLifeCycle.PARTITION_SCALED_UP,
        record.getRequestId(),
        eventRecord);

    emitDistributionsToAdvance(writer, record.getRequestId(), toAdvance);

    final QueueHead head = distribute.getPartitionQueueHead(targetPartitionId);
    if (head != null) {
      final DistributeParallelRecord logEntry = distribute.getLogEntry(head.distSeq());
      if (logEntry == null) {
        throw new IllegalStateException(
            "DISTRIBUTE_LOG missing required distSeq="
                + head.distSeq()
                + " during scale-up of partition="
                + targetPartitionId);
      }
      distributeParallelBehavior.pushQueueHead(targetPartitionId, logEntry, head.catchUpOnly());
    } else {
      // 队列已空（引导快照已齐平 latest）：立即触发安全 GC、回发 SYNC_READY 并完成 1 分区在途扩容 future
      writer.triggerDistributeLogGc();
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
    return PartitionLifecycleLifeCycle.PARTITION_SCALE_UP;
  }

  /** 写事件前预收集因裁低冗余队列项而解除阶段一屏障的在途分发记录快照（供 {@link PartitionSyncCheckProcessor} 复用）。 */
  static List<DistributeParallelRecord> collectDistributionsToAdvance(
      final ImmutableDistributeParallelRepository distribute,
      final int targetPartitionId,
      final long upToDistSeq) {
    final List<DistributeParallelRecord> toAdvance = new ArrayList<>();
    for (final Long distributeId :
        distribute.findDistributionsBecomingEmptyOnPruneUpTo(targetPartitionId, upToDistSeq)) {
      final DistributeParallelRecord distRecord = distribute.getDistribute(distributeId);
      if (distRecord != null
          && distRecord.getLifeCycle() != DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED) {
        final DistributeParallelRecord copy = new DistributeParallelRecord();
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[distRecord.getLength()]);
        distRecord.write(buf, 0);
        copy.wrap(buf, 0, distRecord.getLength());
        toAdvance.add(copy);
      }
    }
    return toAdvance;
  }

  /** 对阶段一归零的分发记录逐条发射后续推进命令。 */
  static void emitDistributionsToAdvance(
      final LogEventWriter writer,
      final long requestId,
      final List<DistributeParallelRecord> toAdvance) {
    for (final DistributeParallelRecord pending : toAdvance) {
      writer.addCommand(
          pending.getDistributeId(),
          pending.isHaveFollowUp()
              ? DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START
              : DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE,
          requestId,
          pending);
    }
  }
}
