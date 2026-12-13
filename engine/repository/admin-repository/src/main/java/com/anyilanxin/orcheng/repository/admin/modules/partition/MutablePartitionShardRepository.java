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
package com.anyilanxin.orcheng.repository.admin.modules.partition;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;

/**
 * 分区分片可写仓储接口：分区分片与代理分片台账及元数据的写入。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface MutablePartitionShardRepository extends ImmutablePartitionShardRepository {
  void save(PartitionShardMetaRecord record);

  void update(PartitionShardMetaRecord record);

  void applied(PartitionShardRecord record);

  void transferred(PartitionShardRecord record);

  /** 移除分区已被转移出去的代理分片标识，分区记录保留（区别于整分区转移的 {@link #transferred}） */
  void transferredRemove(PartitionShardRecord record);
}
