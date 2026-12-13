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
package com.anyilanxin.orcheng.cluster.dispatch.command.partition.processor;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.partition.AbstractPartitionShardProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaLifeCycle;
import com.anyilanxin.orcheng.repository.admin.AdminImmutableRepository;
import com.anyilanxin.orcheng.repository.admin.modules.partition.ImmutablePartitionShardRepository;

/**
 * 分区分片应用命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionShardApplyingProcessor extends AbstractPartitionShardProcessor {
  protected final LogEventWriter writer;
  private final ImmutablePartitionShardRepository partitionShardRepository;
  private final ClusterDispatchClient dispatchClient;

  public PartitionShardApplyingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    dispatchClient = writer.getDispatchClient();
    final AdminImmutableRepository repository = writer.getRepository();
    partitionShardRepository = repository.partitionShardRepository();
  }

  @Override
  public void processRecord(final AdminLogRecord<PartitionShardRecord> record) {
    final PartitionShardRecord value = record.getValue();
    final PartitionShardRecord partitionShard =
        partitionShardRepository.getPartitionShard(
            value.getPartitionGroup(), value.getPartitionId());
    if (partitionShard == null) {
      final PartitionShardMetaRecord partitionShardMeta =
          partitionShardRepository.getPartitionShardMeta();
      final int maxPartitionShardId = partitionShardMeta.getMaxPartitionShardId();
      value.setShardId(maxPartitionShardId + 1);
      partitionShardMeta.setMaxPartitionShardId(maxPartitionShardId + 1);
      writer.addEvent(
          -1, PartitionShardMetaLifeCycle.UPDATED, record.getRequestId(), partitionShardMeta);
      writer.addEvent(-1, PartitionShardLifeCycle.APPLIED, record.getRequestId(), value);
    }
  }

  @Override
  public PartitionShardLifeCycle valueLifeCycle() {
    return PartitionShardLifeCycle.APPLYING;
  }
}
