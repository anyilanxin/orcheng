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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.kvstore.types.StoreValue;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.LinkedHashSet;
import java.util.Set;
import org.agrona.DirectBuffer;

/**
 * 分区分片实体，记录分区组、分区 ID、分片标识符与代理分片标识符集合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionShardEntity extends UnpackedObject implements StoreValue {
  private final StringProperty partitionGroupProp = new StringProperty(1, "PARTITION_GROUP", "");
  private final IntegerProperty partitionIdProp = new IntegerProperty(2, "PARTITION_ID", -1);
  private final IntegerProperty shardIdProp = new IntegerProperty(3, "SHARD_ID", -1);
  private final ArrayProperty<IntegerValue> proxiedShardIdsProp =
      new ArrayProperty<>(4, "PROXIED_SHARD_IDS", IntegerValue::new);

  public PartitionShardEntity() {
    super(4);
    // formatting:off
    declareProperty(partitionGroupProp)
      .declareProperty(partitionIdProp)
      .declareProperty(shardIdProp)
      .declareProperty(proxiedShardIdsProp);
    // formatting:on
  }

  public void wrap(final PartitionShardRecord record) {
    reset();
    setPartitionGroup(record.getPartitionGroup())
        .setPartitionId(record.getPartitionId())
        .setShardId(record.getShardId());
    copyProxiedShardIds(record.proxiedShardIds(), proxiedShardIdsProp);
  }

  public PartitionShardRecord unwrap(final PartitionShardRecord record) {
    record.reset();
    record
        .setPartitionGroup(getPartitionGroup())
        .setPartitionId(getPartitionId())
        .setShardId(getShardId());
    copyProxiedShardIds(proxiedShardIdsProp, record.proxiedShardIds());
    return record;
  }

  private static void copyProxiedShardIds(
      final ArrayProperty<IntegerValue> source, final ArrayProperty<IntegerValue> target) {
    for (final IntegerValue proxiedShardId : source) {
      target.add().setValue(proxiedShardId.getValue());
    }
  }

  /** 所属分区组 */
  public String getPartitionGroup() {
    return bufferAsString(partitionGroupProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getPartitionGroupBuffer() {
    return partitionGroupProp.getValue();
  }

  public PartitionShardEntity setPartitionGroup(final String partitionGroup) {
    if (partitionGroup != null) {
      partitionGroupProp.setValue(wrapString(partitionGroup));
    }
    return this;
  }

  public PartitionShardEntity setPartitionGroup(final DirectBuffer partitionGroup) {
    partitionGroupProp.setValue(partitionGroup);
    return this;
  }

  /** 所属分区 ID */
  public int getPartitionId() {
    return partitionIdProp.getValue();
  }

  public PartitionShardEntity setPartitionId(final int partitionId) {
    partitionIdProp.setValue(partitionId);
    return this;
  }

  /** 分片标识符 */
  public int getShardId() {
    return shardIdProp.getValue();
  }

  public PartitionShardEntity setShardId(final int shardId) {
    shardIdProp.setValue(shardId);
    return this;
  }

  /** 代理分片标识符集合(原始数组访问) */
  public ArrayProperty<IntegerValue> proxiedShardIds() {
    return proxiedShardIdsProp;
  }

  public Set<Integer> getProxiedShardIds() {
    final Set<Integer> set = new LinkedHashSet<>(proxiedShardIdsProp.size());
    for (final IntegerValue proxiedShardId : proxiedShardIdsProp) {
      set.add(proxiedShardId.getValue());
    }
    return set;
  }
}
