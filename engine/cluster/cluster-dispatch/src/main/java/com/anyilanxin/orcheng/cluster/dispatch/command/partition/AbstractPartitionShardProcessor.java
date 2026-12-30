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
package com.anyilanxin.orcheng.cluster.dispatch.command.partition;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventProcessorSingleState;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.protocol.admin.AdminValueType;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardLifeCycle;

/**
 * 分区分片治理命令处理器抽象基类。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public abstract class AbstractPartitionShardProcessor
    implements LogEventProcessorSingleState<PartitionShardRecord> {
  protected final LogEventWriter writer;

  public AbstractPartitionShardProcessor(final LogEventWriter writer) {
    this.writer = writer;
  }

  @Override
  public AdminValueType valueType() {
    return AdminValueType.PARTITION_SHARD;
  }

  @Override
  public abstract PartitionShardLifeCycle valueLifeCycle();
}
