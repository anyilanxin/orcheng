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
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区受管分区批量预登记命令处理器（响应调度中心初始化计划或启动稳态对账）： 写入 {@code PARTITION_REGISTERED}
 * 幂等登记权威台账；若新登记分区在历史补队后队首非空且当前在线，立即推送队首；事务提交后回调完成挂起的 Future。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelPartitionRegisterProcessor
    extends AbstractDistributeParallelProcessor {
  private static final Logger LOG =
      LoggerFactory.getLogger(DistributeParallelPartitionRegisterProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelPartitionRegisterProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final List<Integer> validIds =
        value.getDistributeIndex().stream()
            .filter(id -> id != null && id > 0 && id != Protocol.DEPLOYMENT_PARTITION)
            .distinct()
            .sorted()
            .toList();
    final long requestKey = record.getKey();
    if (!validIds.isEmpty()) {
      LOG.info("Registering authoritative managed partitions on partition 1: {}", validIds);
      final DistributeParallelRecord eventRecord =
          new DistributeParallelRecord().setDistributeIndex(validIds);
      writer.addEvent(
          requestKey,
          DistributeParallelLifeCycle.PARTITION_REGISTERED,
          record.getRequestId(),
          eventRecord);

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
    writer.addSideEffect(
        () -> {
          writer.notifyPartitionsRegistered(requestKey);
          return true;
        });
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.PARTITION_REGISTER;
  }
}
