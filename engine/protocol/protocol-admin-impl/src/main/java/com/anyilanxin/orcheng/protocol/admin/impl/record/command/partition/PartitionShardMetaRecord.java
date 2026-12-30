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
package com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition;

import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import java.util.ArrayList;
import java.util.List;

/**
 * 分区分片元数据实体，记录元数据版本号、创建与更新时间，以及分区分片列表。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionShardMetaRecord extends UnifiedRecordValue<PartitionShardMetaRecord>
    implements PartitionShardMetaRecordValue {
  private final IntegerProperty versionProp = new IntegerProperty(1, "VERSION", 0);
  private final LongProperty createTimeProp = new LongProperty(2, "CREATE_TIME", -1);
  private final LongProperty updateTimeProp = new LongProperty(3, "UPDATE_TIME", -1);
  private final ArrayProperty<PartitionShardRecord> sourcesProp =
      new ArrayProperty<>(4, "SOURCES", PartitionShardRecord::new);
  private final IntegerProperty maxPartitionShardIdProp =
      new IntegerProperty(5, "MAX_PARTITION_SOURCE_ID", 0);

  public PartitionShardMetaRecord() {
    super(5);
    // formatting:off
    declareProperty(versionProp)
      .declareProperty(createTimeProp)
      .declareProperty(updateTimeProp)
      .declareProperty(sourcesProp)
      .declareProperty(maxPartitionShardIdProp);
    // formatting:on
  }

  @Override
  public int getVersion() {
    return versionProp.getValue();
  }

  public PartitionShardMetaRecord setVersion(final int version) {
    versionProp.setValue(version);
    return this;
  }

  @Override
  public long getCreateTime() {
    return createTimeProp.getValue();
  }

  public PartitionShardMetaRecord setCreateTime(final long createTime) {
    createTimeProp.setValue(createTime);
    return this;
  }

  @Override
  public long getUpdateTime() {
    return updateTimeProp.getValue();
  }

  public PartitionShardMetaRecord setUpdateTime(final long updateTime) {
    updateTimeProp.setValue(updateTime);
    return this;
  }

  /** 已分配的最大分区分片标识符 */
  @Override
  public int getMaxPartitionShardId() {
    return maxPartitionShardIdProp.getValue();
  }

  public PartitionShardMetaRecord setMaxPartitionShardId(final int maxPartitionShardId) {
    maxPartitionShardIdProp.setValue(maxPartitionShardId);
    return this;
  }

  /** 分区分片列表(原始数组访问) */
  public ArrayProperty<PartitionShardRecord> sources() {
    return sourcesProp;
  }

  @Override
  public List<PartitionShardRecordValue> getSources() {
    final List<PartitionShardRecordValue> list = new ArrayList<>(sourcesProp.size());
    for (final PartitionShardRecord source : sourcesProp) {
      list.add(source);
    }
    return list;
  }

  public List<PartitionShardRecord> getSourcesRecord() {
    final List<PartitionShardRecord> list = new ArrayList<>(sourcesProp.size());
    for (final PartitionShardRecord source : sourcesProp) {
      list.add(source);
    }
    return list;
  }

  @Override
  protected PartitionShardMetaRecord newRecord() {
    return new PartitionShardMetaRecord();
  }
}
