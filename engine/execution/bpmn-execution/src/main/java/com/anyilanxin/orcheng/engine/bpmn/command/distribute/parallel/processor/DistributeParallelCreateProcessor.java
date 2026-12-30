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
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.AbstractDistributeParallelProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * 并行分发创建命令处理器：分配全局递增 {@code distSeq}，严格仅取调度中心维护的受管分区权威台账作为目标集（排除自身）， 不再混入 SWIM 在线视图；在线/离线判定仅发生在
 * {@code DISTRIBUTE_START} 推送阶段。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelCreateProcessor extends AbstractDistributeParallelProcessor {
  final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;

  public DistributeParallelCreateProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    value.setDistributeId(writer.nextShardKey());
    value.setStartTime(writer.millis());
    value.setDistSeq(distribute.getLatestDistSeq() + 1L);
    final int partitionId = writer.getPartitionId();
    // 权威目标集完全取自调度中心维护的受管分区台账（排除 1 分区自身），
    // 不再混入 SWIM 在线视图；在线/离线判定仅发生在 DISTRIBUTE_START 推送阶段。
    final Set<Integer> targets = new TreeSet<>(distribute.getManagedPartitionIds());
    targets.remove(partitionId);
    final List<Integer> distributeIndexSet = new ArrayList<>(targets);
    value.setDistributeIndex(distributeIndexSet);
    writer.addEvent(
        value.getDistributeId(),
        DistributeParallelLifeCycle.CREATE_DISTRIBUTED,
        record.getRequestId(),
        value);
    if (distributeIndexSet.isEmpty()) {
      if (value.isHaveFollowUp()) {
        writer.addCommand(
            value.getDistributeId(),
            DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START,
            record.getRequestId(),
            value);
      } else {
        writer.addCommand(
            value.getDistributeId(),
            DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE,
            record.getRequestId(),
            value);
      }
      return;
    }

    writer.addCommand(
        value.getDistributeId(),
        DistributeParallelLifeCycle.DISTRIBUTE_START,
        record.getRequestId(),
        value);
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.CREATE_DISTRIBUTE;
  }
}
