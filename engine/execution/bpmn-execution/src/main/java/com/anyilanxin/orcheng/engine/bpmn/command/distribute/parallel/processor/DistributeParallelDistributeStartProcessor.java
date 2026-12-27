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
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.AbstractDistributeParallelProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 并行分发启动命令处理器（按目标分区队首有序推送 {@code DISTRIBUTE_APPLY}）：
 *
 * <ul>
 *   <li>若携带 {@code currentDistributeIndex > 0}（来自 {@code DistributeParallelChecker} 周期重推），
 *       仅推送该分区当前队首（同时覆盖正常与 {@code catchUpOnly} 补发）；
 *   <li>否则（新建分发首次扇出），对仍在线且本条即为其队首的目标分区立即推送；离线分区保留在队列中等待恢复追平， 仅缩容 {@code DIST_PARTITION_REMOVE}
 *       允许摘除死分区。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelDistributeStartProcessor
    extends AbstractDistributeParallelProcessor {
  private static final Logger LOG =
      LoggerFactory.getLogger(DistributeParallelDistributeStartProcessor.class);
  private final LogEventWriter writer;
  private final DistributeParallelBehavior distributeParallelBehavior;
  private final ImmutableDistributeParallelRepository distribute;

  public DistributeParallelDistributeStartProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    distributeParallelBehavior = behavior.distributeParallelBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final IntHashSet activityPartitionIds = writer.getActivityPartitionIds();
    if (activityPartitionIds.isEmpty()) {
      return;
    }

    // 单分区队首重推路径（checker 驱动，覆盖正常与 catchUpOnly 追平）
    final int targetedPartition = value.getCurrentDistributeIndex();
    if (targetedPartition > 0) {
      pushHeadIfActive(targetedPartition, activityPartitionIds);
      return;
    }

    // 新建分发首次扇出路径
    final DistributeParallelRecord existing = distribute.getDistribute(value.getDistributeId());
    if (existing == null
        || existing.getLifeCycle() == DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED) {
      return;
    }
    final List<Integer> remainIndex = distribute.getDistributeRemainIndex(value.getDistributeId());
    if (remainIndex.isEmpty()) {
      return;
    }
    final long mySeq = existing.getDistSeq();
    LOG.debug(
        "Distributing data to other partitions for distribute {} (distSeq={})",
        value.getDistributeId(),
        mySeq);
    for (final Integer partitionId : remainIndex) {
      if (!activityPartitionIds.contains(partitionId)) {
        // 离线分区保留在队列中等待恢复追平，严禁按死目标摘除
        continue;
      }
      final QueueHead head = distribute.getPartitionQueueHead(partitionId);
      if (head == null || (mySeq > 0L && head.distSeq() != mySeq)) {
        // 已有更早未确认分发挡在队首，等待 ACK 流水线自动续推
        continue;
      }
      final DistributeParallelRecord logEntry =
          head.distSeq() > 0L ? distribute.getLogEntry(head.distSeq()) : existing;
      if (logEntry == null) {
        throw new IllegalStateException(
            "DISTRIBUTE_LOG missing required distSeq="
                + head.distSeq()
                + " for partition="
                + partitionId);
      }
      distributeParallelBehavior.pushQueueHead(partitionId, logEntry, head.catchUpOnly());
      existing.setCurrentDistributeIndex(partitionId);
      writer.addEvent(
          value.getDistributeId(),
          DistributeParallelLifeCycle.DISTRIBUTE_CONTINUED,
          record.getRequestId(),
          existing);
    }
  }

  private void pushHeadIfActive(final int partitionId, final IntHashSet activityPartitionIds) {
    if (!activityPartitionIds.contains(partitionId)) {
      return;
    }
    final QueueHead head = distribute.getPartitionQueueHead(partitionId);
    if (head == null) {
      return;
    }
    final DistributeParallelRecord logEntry = distribute.getLogEntry(head.distSeq());
    if (logEntry == null) {
      throw new IllegalStateException(
          "DISTRIBUTE_LOG missing required distSeq="
              + head.distSeq()
              + " while retrying partition="
              + partitionId);
    }
    distributeParallelBehavior.pushQueueHead(partitionId, logEntry, head.catchUpOnly());
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.DISTRIBUTE_START;
  }
}
