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
import com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.AbstractPartitionLifecycleProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import java.util.ArrayList;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区缩容移除分区命令处理器（{@code PARTITION_REMOVE}）：原子摘除受管分区、清空其分发队列、解除被其阻塞的在途分发并立即推进阶段二/完结， 同时触发一次安全 GC。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class PartitionRemoveProcessor extends AbstractPartitionLifecycleProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionRemoveProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;

  public PartitionRemoveProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
  }

  @Override
  public void processRecord(final BusinessLogRecord<PartitionLifecycleRecord> record) {
    final PartitionLifecycleRecord value = record.getValue();
    final int removedPartitionId = value.getPartitionId();
    LOG.info("Removing shrunk partition={} from distribution registry", removedPartitionId);

    // 写事件前先收集将被解除阻塞的在途分发记录快照
    final List<DistributeParallelRecord> toAdvance = new ArrayList<>();
    for (final Long distributeId :
        distribute.findDistributionsBecomingEmptyOnRemove(removedPartitionId)) {
      final DistributeParallelRecord existing = distribute.getDistribute(distributeId);
      if (existing != null
          && existing.getLifeCycle() != DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED) {
        final DistributeParallelRecord copy = new DistributeParallelRecord();
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[existing.getLength()]);
        existing.write(buf, 0);
        copy.wrap(buf, 0, existing.getLength());
        toAdvance.add(copy);
      }
    }

    final PartitionLifecycleRecord eventRecord =
        new PartitionLifecycleRecord()
            .setPartitionId(removedPartitionId)
            .setLifeCycle(PartitionLifecycleLifeCycle.PARTITION_REMOVED);
    writer.addEvent(
        removedPartitionId,
        PartitionLifecycleLifeCycle.PARTITION_REMOVED,
        record.getRequestId(),
        eventRecord);

    for (final DistributeParallelRecord pending : toAdvance) {
      writer.addCommand(
          pending.getDistributeId(),
          pending.isHaveFollowUp()
              ? DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START
              : DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE,
          record.getRequestId(),
          pending);
    }
    writer.triggerDistributeLogGc();
    writer.addSideEffect(
        () -> {
          writer.notifyPartitionRemoved(removedPartitionId);
          return true;
        });
  }

  @Override
  public PartitionLifecycleLifeCycle valueLifeCycle() {
    return PartitionLifecycleLifeCycle.PARTITION_REMOVE;
  }
}
