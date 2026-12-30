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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 非 1 分区同步就绪命令处理器（{@code PARTITION_SYNC_READY}）：核验本地水位不落后于 {@code readySeq} 后打开开始定时启动闸门、 停止 {@code
 * PartitionSyncChecker} 周期探测，并通知在途扩容同步 future 完成。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class PartitionSyncReadyProcessor extends AbstractPartitionLifecycleProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionSyncReadyProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public PartitionSyncReadyProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<PartitionLifecycleRecord> record) {
    final long readyDistSeq = record.getValue().getLastAppliedDistSeq();
    final long localWm = distribute.getLastAppliedDistSeq();
    if (localWm < readyDistSeq) {
      // 防御陈旧 SYNC_READY 在新部署到达后误开闸，立刻回发同步检查补齐
      LOG.warn(
          "Stale PARTITION_SYNC_READY on partition={} (localWm={} < readyDistSeq={}); re-checking",
          writer.getPartitionId(),
          localWm,
          readyDistSeq);
      distributeParallelBehavior.sendSyncCheck(writer.getPartitionId(), localWm);
      return;
    }
    LOG.info(
        "Partition={} distribution sync ready at distSeq={}; opening start timer gate",
        writer.getPartitionId(),
        localWm);
    writer.addSideEffect(
        () -> {
          writer.timerChecker().openStartTimerGate();
          writer.stopPartitionSyncChecker();
          return true;
        });
  }

  @Override
  public PartitionLifecycleLifeCycle valueLifeCycle() {
    return PartitionLifecycleLifeCycle.PARTITION_SYNC_READY;
  }
}
