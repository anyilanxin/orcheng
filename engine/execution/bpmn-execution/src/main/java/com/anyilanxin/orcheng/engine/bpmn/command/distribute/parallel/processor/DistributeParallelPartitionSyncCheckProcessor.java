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
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区启动/空洞同步检查命令处理器：确保目标分区在受管集合中、以双侧较大水位核验缺口（单调不回退防迟到旧包）并按 {@code catchUpOnly=true}
 * 补队推送；队列已空且水位齐平时立即回告 {@code PARTITION_SYNC_READY}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelPartitionSyncCheckProcessor
    extends AbstractDistributeParallelProcessor {
  private static final Logger LOG =
      LoggerFactory.getLogger(DistributeParallelPartitionSyncCheckProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelPartitionSyncCheckProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final int targetPartitionId = value.getSyncPartitionId();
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
    // 单调不回退：已记录的 ackedDistSeq 反映目标分区已提交水位，避免迟到旧 SYNC_CHECK 回滚并命中已 GC 区间
    final long effectiveWm = Math.max(localWm, managed.ackedDistSeq());

    if (effectiveWm < latest) {
      final DistributeParallelRecord syncEvent =
          new DistributeParallelRecord()
              .setSyncPartitionId(targetPartitionId)
              .setLastAppliedDistSeq(effectiveWm);
      writer.addEvent(
          targetPartitionId,
          DistributeParallelLifeCycle.PARTITION_SCALED_UP,
          record.getRequestId(),
          syncEvent);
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
    }
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.PARTITION_SYNC_CHECK;
  }
}
