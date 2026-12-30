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
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区受管分区批量登记命令处理器（「只要登记存在即记账」）：
 *
 * <ul>
 *   <li>{@code scaleUpPreRegister == true}：扩容引导前登记（写入 {@code awaitingScaleUp=true}，不补插旧 {@code
 *       1..latest}，但立即纳入新部署记账与 GC 下界）；
 *   <li>{@code scaleUpPreRegister == false}：初始化/稳态对账正式登记（如历史补队后队首非空且在线，立即推送队首）。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class PartitionRegisterProcessor extends AbstractPartitionLifecycleProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionRegisterProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public PartitionRegisterProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<PartitionLifecycleRecord> record) {
    final PartitionLifecycleRecord value = record.getValue();
    final List<Integer> validIds =
        value.getPartitionIds().stream()
            .filter(id -> id != null && id > 0 && id != Protocol.DEPLOYMENT_PARTITION)
            .distinct()
            .sorted()
            .toList();
    final long requestKey = record.getKey();
    final boolean scaleUpPreRegister = value.isScaleUpPreRegister();
    if (!validIds.isEmpty()) {
      LOG.info(
          "Registering authoritative managed partitions on partition 1: {} (scaleUpPreRegister={})",
          validIds,
          scaleUpPreRegister);
      final PartitionLifecycleRecord eventRecord =
          new PartitionLifecycleRecord()
              .setPartitionIds(validIds)
              .setScaleUpPreRegister(scaleUpPreRegister)
              .setLifeCycle(PartitionLifecycleLifeCycle.PARTITION_REGISTERED);
      writer.addEvent(
          requestKey,
          PartitionLifecycleLifeCycle.PARTITION_REGISTERED,
          record.getRequestId(),
          eventRecord);

      if (!scaleUpPreRegister) {
        final IntHashSet active = writer.getActivityPartitionIds();
        for (final Integer partitionId : validIds) {
          if (!active.contains(partitionId)) {
            continue;
          }
          final QueueHead head = distribute.getPartitionQueueHead(partitionId);
          if (head == null) {
            continue;
          }
          final DistributeParallelRecord logEntry = distribute.getLogEntry(head.distSeq());
          if (logEntry == null) {
            throw new IllegalStateException(
                "DISTRIBUTE_LOG missing required distSeq="
                    + head.distSeq()
                    + " while pushing registered partition="
                    + partitionId);
          }
          distributeParallelBehavior.pushQueueHead(partitionId, logEntry, head.catchUpOnly());
        }
      }
    }
    writer.addSideEffect(
        () -> {
          writer.notifyPartitionsRegistered(requestKey);
          return true;
        });
  }

  @Override
  public PartitionLifecycleLifeCycle valueLifeCycle() {
    return PartitionLifecycleLifeCycle.PARTITION_REGISTER;
  }
}
