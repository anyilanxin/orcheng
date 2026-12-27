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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.structpack.value.ValueArray;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 并行分发启动后命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelDistributeAfterStartProcessor
    extends AbstractDistributeParallelProcessor {
  final LogEventWriter writer;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelDistributeAfterStartProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    distributeParallelBehavior = behavior.distributeParallelBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final List<Integer> activeIds = new ArrayList<>(writer.getActivityPartitionIds());
    if (activeIds.isEmpty()) {
      return;
    }
    final var managedIds =
        writer.getRepository().distributeParallelRepository().getManagedPartitionIds();
    final List<Integer> activityPartitionIds;
    if (!managedIds.isEmpty()) {
      final var allowed = new java.util.HashSet<>(managedIds);
      allowed.add(com.anyilanxin.orcheng.protocol.common.Protocol.DEPLOYMENT_PARTITION);
      final List<Integer> intersection =
          activeIds.stream().filter(allowed::contains).sorted(Integer::compareTo).toList();
      activityPartitionIds = intersection.isEmpty() ? activeIds : new ArrayList<>(intersection);
    } else {
      activityPartitionIds = activeIds;
    }
    activityPartitionIds.sort(Integer::compareTo);
    final int targetIndex = resolveTargetIndex(value, activityPartitionIds.size());
    value.setDistributeAfterIndex(activityPartitionIds.get(targetIndex));
    value.setLifeCycle(DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED);
    writer.addEvent(
        value.getDistributeId(),
        DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED,
        record.getRequestId(),
        value);
    distributeParallelBehavior.distributeParallelAfter(value, value.getDistributeAfterIndex());
  }

  /**
   * 阶段二路由亲和：部署载荷含流程定义时，按首条定义的 {@code (tenantId, processDefinitionKey)} 确定性哈希选分区，
   * 使同定义历代版本默认命中同一分区；其余场景回落 {@code distributeId} 取模。
   */
  private int resolveTargetIndex(final DistributeParallelRecord value, final int partitionCount) {
    if (value.getDistributeRecord() instanceof DeploymentRecord deploymentRecord) {
      final ValueArray<ProcessDefinitionRecord> definitions = deploymentRecord.processDefinitions();
      final var it = definitions.iterator();
      if (it.hasNext()) {
        final ProcessDefinitionRecord first = it.next();
        final int hash = Objects.hash(first.getTenantId(), first.getProcessDefinitionKey());
        return Math.floorMod(hash, partitionCount);
      }
    }
    return Math.floorMod(value.getDistributeId(), partitionCount);
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START;
  }
}
