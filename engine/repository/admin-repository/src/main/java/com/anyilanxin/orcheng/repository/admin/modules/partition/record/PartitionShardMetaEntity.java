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
package com.anyilanxin.orcheng.repository.admin.modules.partition.record;

import com.anyilanxin.orcheng.kvstore.types.StoreValue;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;

/**
 * 分区分片元数据实体，记录元数据版本号、创建与更新时间。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionShardMetaEntity extends UnpackedObject implements StoreValue {
  private final IntegerProperty versionProp = new IntegerProperty(1, "VERSION", 0);
  private final LongProperty createTimeProp = new LongProperty(2, "CREATE_TIME", -1);
  private final LongProperty updateTimeProp = new LongProperty(3, "UPDATE_TIME", -1);
  private final IntegerProperty maxPartitionShardIdProp =
      new IntegerProperty(5, "MAX_PARTITION_SOURCE_ID", 0);

  public PartitionShardMetaEntity() {
    super(4);
    // formatting:off
    declareProperty(versionProp)
      .declareProperty(createTimeProp)
      .declareProperty(updateTimeProp)
      .declareProperty(maxPartitionShardIdProp);
    // formatting:on
  }

  public void wrap(final PartitionShardMetaRecord record) {
    reset();
    setVersion(record.getVersion())
        .setCreateTime(record.getCreateTime())
        .setUpdateTime(record.getUpdateTime())
        .setMaxPartitionShardId(record.getMaxPartitionShardId());
  }

  public PartitionShardMetaRecord unwrap(final PartitionShardMetaRecord record) {
    record.reset();
    return record
        .setVersion(getVersion())
        .setCreateTime(getCreateTime())
        .setUpdateTime(getUpdateTime())
        .setMaxPartitionShardId(getMaxPartitionShardId());
  }

  public int getVersion() {
    return versionProp.getValue();
  }

  public PartitionShardMetaEntity setVersion(final int version) {
    versionProp.setValue(version);
    return this;
  }

  public long getCreateTime() {
    return createTimeProp.getValue();
  }

  public PartitionShardMetaEntity setCreateTime(final long createTime) {
    createTimeProp.setValue(createTime);
    return this;
  }

  public long getUpdateTime() {
    return updateTimeProp.getValue();
  }

  public PartitionShardMetaEntity setUpdateTime(final long updateTime) {
    updateTimeProp.setValue(updateTime);
    return this;
  }

  /** 已分配的最大分区分片标识符 */
  public int getMaxPartitionShardId() {
    return maxPartitionShardIdProp.getValue();
  }

  public PartitionShardMetaEntity setMaxPartitionShardId(final int maxPartitionShardId) {
    maxPartitionShardIdProp.setValue(maxPartitionShardId);
    return this;
  }
}
