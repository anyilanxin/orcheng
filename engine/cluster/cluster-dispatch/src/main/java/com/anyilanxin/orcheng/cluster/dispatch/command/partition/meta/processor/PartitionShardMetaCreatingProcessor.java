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
package com.anyilanxin.orcheng.cluster.dispatch.command.partition.meta.processor;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.partition.meta.AbstractPartitionShardMetaProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaLifeCycle;

/**
 * 分区分片元数据创建命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionShardMetaCreatingProcessor extends AbstractPartitionShardMetaProcessor {
  protected final LogEventWriter writer;

  public PartitionShardMetaCreatingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
  }

  @Override
  public void processRecord(final AdminLogRecord<PartitionShardMetaRecord> record) {
    // 幂等守卫：既有分区分片元数据存在时禁止重复初始化覆盖台账
    if (writer.getRepository().partitionShardRepository().getPartitionShardMeta() != null) {
      return;
    }
    final PartitionShardMetaRecord value = record.getValue();
    writer.addEvent(-1, PartitionShardMetaLifeCycle.CREATED, record.getRequestId(), value);
  }

  @Override
  public PartitionShardMetaLifeCycle valueLifeCycle() {
    return PartitionShardMetaLifeCycle.CREATING;
  }
}
