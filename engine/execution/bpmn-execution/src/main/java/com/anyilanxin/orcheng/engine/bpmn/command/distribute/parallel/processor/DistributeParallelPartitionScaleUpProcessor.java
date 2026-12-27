/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区扩容同步命令处理器：原子登记新分区到受管集合、按 {@code catchUpOnly=true} 补插 {@code (S_snap, latestDistSeq]}
 * 缺口流水；队列非空立即推队首，队空则立即回告 {@code PARTITION_SYNC_READY}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelPartitionScaleUpProcessor
    extends AbstractDistributeParallelProcessor {
  private static final Logger LOG =
      LoggerFactory.getLogger(DistributeParallelPartitionScaleUpProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelPartitionScaleUpProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final int targetPartitionId = value.getSyncPartitionId();
    final long snapDistSeq = value.getLastAppliedDistSeq();
    final long latest = distribute.getLatestDistSeq();

    LOG.info(
        "Scaling up distribution for partition={} from snapDistSeq={} to latestDistSeq={}",
        targetPartitionId,
        snapDistSeq,
        latest);
    writer.addEvent(
        targetPartitionId,
        DistributeParallelLifeCycle.PARTITION_SCALED_UP,
        record.getRequestId(),
        value);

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
      distributeParallelBehavior.sendSyncReady(targetPartitionId, latest);
    }
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.PARTITION_SCALE_UP;
  }
}
