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
package com.anyilanxin.orcheng.store.admin.modules.partition.applier;

import com.anyilanxin.orcheng.protocol.admin.AdminValueType;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaLifeCycle;
import com.anyilanxin.orcheng.store.admin.AdminApplier;

/**
 * 分区分片元数据 Record 应用器接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface PartitionShardMetaApplier extends AdminApplier<PartitionShardMetaRecord> {
  @Override
  default AdminValueType valueType() {
    return AdminValueType.PARTITION_SHARD_META;
  }

  @Override
  PartitionShardMetaLifeCycle lifeCycle();
}
