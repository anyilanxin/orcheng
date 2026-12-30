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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.LinkedHashSet;
import java.util.Set;
import org.agrona.DirectBuffer;

/**
 * 分区分片记录，描述分区组、分区 ID、分片标识符、代理分片标识符集合与来源分区组、来源分区 ID。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionShardRecord extends UnifiedRecordValue<PartitionShardRecord>
    implements PartitionShardRecordValue {
  private final StringProperty partitionGroupProp = new StringProperty(1, "PARTITION_GROUP", "");
  private final IntegerProperty partitionIdProp = new IntegerProperty(2, "PARTITION_ID", -1);
  private final IntegerProperty shardIdProp = new IntegerProperty(3, "SHARD_ID", -1);
  private final ArrayProperty<IntegerValue> proxiedShardIdsProp =
      new ArrayProperty<>(4, "PROXIED_SHARD_IDS", IntegerValue::new);
  private final StringProperty sourcePartitionGroupProp =
      new StringProperty(5, "SOURCE_PARTITION_GROUP", "");
  private final IntegerProperty sourcePartitionIdProp =
      new IntegerProperty(6, "SOURCE_PARTITION_ID", -1);

  public PartitionShardRecord() {
    super(6);
    // formatting:off
    declareProperty(partitionGroupProp)
      .declareProperty(partitionIdProp)
      .declareProperty(shardIdProp)
      .declareProperty(proxiedShardIdsProp)
      .declareProperty(sourcePartitionGroupProp)
      .declareProperty(sourcePartitionIdProp);
    // formatting:on
  }

  /** 所属分区组 */
  @Override
  public String getPartitionGroup() {
    return bufferAsString(partitionGroupProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getPartitionGroupBuffer() {
    return partitionGroupProp.getValue();
  }

  public PartitionShardRecord setPartitionGroup(final String partitionGroup) {
    if (partitionGroup != null) {
      partitionGroupProp.setValue(wrapString(partitionGroup));
    }
    return this;
  }

  public PartitionShardRecord setPartitionGroup(final DirectBuffer partitionGroup) {
    partitionGroupProp.setValue(partitionGroup);
    return this;
  }

  /** 所属分区 ID */
  @Override
  public int getPartitionId() {
    return partitionIdProp.getValue();
  }

  public PartitionShardRecord setPartitionId(final int partitionId) {
    partitionIdProp.setValue(partitionId);
    return this;
  }

  /** 分片标识符 */
  @Override
  public int getShardId() {
    return shardIdProp.getValue();
  }

  public PartitionShardRecord setShardId(final int shardId) {
    shardIdProp.setValue(shardId);
    return this;
  }

  /** 代理分片标识符集合(原始数组访问) */
  public ArrayProperty<IntegerValue> proxiedShardIds() {
    return proxiedShardIdsProp;
  }

  @Override
  public Set<Integer> getProxiedShardIds() {
    final Set<Integer> set = new LinkedHashSet<>(proxiedShardIdsProp.size());
    for (final IntegerValue proxiedShardId : proxiedShardIdsProp) {
      set.add(proxiedShardId.getValue());
    }
    return set;
  }

  /** 目标分区组 */
  @Override
  public String getSourcePartitionGroup() {
    return bufferAsString(sourcePartitionGroupProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getSourcePartitionGroupBuffer() {
    return sourcePartitionGroupProp.getValue();
  }

  public PartitionShardRecord setSourcePartitionGroup(final String targetPartitionGroup) {
    if (targetPartitionGroup != null) {
      sourcePartitionGroupProp.setValue(wrapString(targetPartitionGroup));
    }
    return this;
  }

  public PartitionShardRecord setSourcePartitionGroup(final DirectBuffer targetPartitionGroup) {
    sourcePartitionGroupProp.setValue(targetPartitionGroup);
    return this;
  }

  /** 原分区 ID */
  @Override
  public int getSourcePartitionId() {
    return sourcePartitionIdProp.getValue();
  }

  public PartitionShardRecord setSourcePartitionId(final int targetPartitionId) {
    sourcePartitionIdProp.setValue(targetPartitionId);
    return this;
  }

  @Override
  protected PartitionShardRecord newRecord() {
    return new PartitionShardRecord();
  }
}
