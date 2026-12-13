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

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.ADMIN_RAFT_GROUP;

import com.anyilanxin.orcheng.kvstore.ColumnFamily;
import com.anyilanxin.orcheng.kvstore.KvStore;
import com.anyilanxin.orcheng.kvstore.TransactionContext;
import com.anyilanxin.orcheng.kvstore.types.CompositeKeyType;
import com.anyilanxin.orcheng.kvstore.types.IntType;
import com.anyilanxin.orcheng.kvstore.types.StringType;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.repository.admin.AdminRepositoryColumnFamilies;
import com.anyilanxin.orcheng.repository.admin.modules.partition.record.PartitionShardEntity;
import com.anyilanxin.orcheng.repository.admin.modules.partition.record.PartitionShardMetaEntity;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 分区分片与代理分片台账仓储实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionShardRepository implements MutablePartitionShardRepository {
  private static final int PARTITION_SHARD_META_KEY = 2;
  private final IntType partitionShardMetaDbKey;
  private final PartitionShardMetaEntity partitionShardMetaValueType;
  private final PartitionShardMetaRecord partitionShardMetaBuffer;
  private final ColumnFamily<IntType, PartitionShardMetaEntity> partitionShardMetaColumnFamily;

  private final StringType partitionGroupDbKey;
  private final IntType partitionIdDbKey;
  private final PartitionShardEntity partitionShardValueType;
  private final PartitionShardRecord partitionShardBuffer;
  private final CompositeKeyType<StringType, IntType> partitionGroupIdCompositeKey;
  private final ColumnFamily<CompositeKeyType<StringType, IntType>, PartitionShardEntity>
      partitionShardColumnFamily;

  public PartitionShardRepository(
      final KvStore<AdminRepositoryColumnFamilies> db, final TransactionContext transaction) {
    partitionShardMetaDbKey = new IntType();
    partitionShardMetaDbKey.wrapInt(PARTITION_SHARD_META_KEY);
    partitionShardMetaValueType = new PartitionShardMetaEntity();
    partitionShardMetaBuffer = new PartitionShardMetaRecord();
    partitionShardMetaColumnFamily =
        db.createColumnFamily(
            AdminRepositoryColumnFamilies.PARTITION_SHARD_META,
            transaction,
            partitionShardMetaDbKey,
            partitionShardMetaValueType);

    partitionGroupDbKey = new StringType();
    partitionIdDbKey = new IntType();
    partitionShardValueType = new PartitionShardEntity();
    partitionShardBuffer = new PartitionShardRecord();
    partitionGroupIdCompositeKey = new CompositeKeyType<>(partitionGroupDbKey, partitionIdDbKey);
    partitionShardColumnFamily =
        db.createColumnFamily(
            AdminRepositoryColumnFamilies.PARTITION_SHARD,
            transaction,
            partitionGroupIdCompositeKey,
            partitionShardValueType);
  }

  @Override
  public void save(final PartitionShardMetaRecord record) {
    partitionShardMetaValueType.wrap(record);
    partitionShardMetaColumnFamily.put(partitionShardMetaDbKey, partitionShardMetaValueType);
  }

  @Override
  public void update(final PartitionShardMetaRecord record) {
    partitionShardMetaValueType.wrap(record);
    partitionShardMetaColumnFamily.put(partitionShardMetaDbKey, partitionShardMetaValueType);
  }

  @Override
  public void applied(final PartitionShardRecord record) {
    partitionGroupDbKey.wrapString(record.getPartitionGroup());
    partitionIdDbKey.wrapInt(record.getPartitionId());
    partitionShardValueType.wrap(record);
    partitionShardColumnFamily.put(partitionGroupIdCompositeKey, partitionShardValueType);
  }

  @Override
  public void transferred(final PartitionShardRecord record) {
    // 目标分区合并转移分片标识符（含被缩分区降格的自身 shardId）； 执行期与 ack 期会各应用一次，已持有的标识不重复追加
    partitionGroupDbKey.wrapString(record.getPartitionGroup());
    partitionIdDbKey.wrapInt(record.getPartitionId());
    if (partitionShardColumnFamily.get(partitionGroupIdCompositeKey) != null) {
      final Set<Integer> existing = partitionShardValueType.getProxiedShardIds();
      for (final IntegerValue proxiedShardId : record.proxiedShardIds()) {
        if (!existing.contains(proxiedShardId.getValue())) {
          partitionShardValueType.proxiedShardIds().add().setValue(proxiedShardId.getValue());
        }
      }
      partitionShardColumnFamily.put(partitionGroupIdCompositeKey, partitionShardValueType);
    }

    // 原分区删除分片标识符
    partitionGroupDbKey.wrapString(record.getSourcePartitionGroup());
    partitionIdDbKey.wrapInt(record.getSourcePartitionId());
    partitionShardColumnFamily.delete(partitionGroupIdCompositeKey);
  }

  @Override
  public void transferredRemove(final PartitionShardRecord record) {
    final PartitionShardRecord stored =
        getPartitionShard(record.getPartitionGroup(), record.getPartitionId());
    if (stored == null) {
      return;
    }
    // 代理分片集合无单条删除能力，移除已转移标识后整记录重写
    final PartitionShardRecord updated =
        new PartitionShardRecord()
            .setPartitionGroup(stored.getPartitionGroup())
            .setPartitionId(stored.getPartitionId())
            .setShardId(stored.getShardId())
            .setSourcePartitionGroup(stored.getSourcePartitionGroup())
            .setSourcePartitionId(stored.getSourcePartitionId());
    for (final Integer proxiedShardId : stored.getProxiedShardIds()) {
      if (proxiedShardId != record.getShardId()) {
        updated.proxiedShardIds().add().setValue(proxiedShardId);
      }
    }
    applied(updated);
  }

  @Override
  public PartitionShardRecord getPartitionShard(
      final String partitionGroup, final int partitionId) {
    partitionGroupDbKey.wrapString(partitionGroup);
    partitionIdDbKey.wrapInt(partitionId);
    if (partitionShardColumnFamily.get(partitionGroupIdCompositeKey) != null) {
      return partitionShardValueType.unwrap(partitionShardBuffer);
    }
    return null;
  }

  @Override
  public List<PartitionShardRecord> getPartitionShards() {
    final List<PartitionShardRecord> result = new ArrayList<>();
    partitionShardColumnFamily.forEach(
        _ -> result.add(partitionShardValueType.unwrap(new PartitionShardRecord())));
    return result;
  }

  @Override
  public List<PartitionShardRecord> getPartitionProxiedShards() {
    final List<PartitionShardRecord> partitionShards = getPartitionShards();
    return partitionShards.stream()
        .filter(
            v ->
                !v.getProxiedShardIds().isEmpty()
                    && !ADMIN_RAFT_GROUP.equalsIgnoreCase(v.getPartitionGroup()))
        .toList();
  }

  @Override
  public PartitionShardMetaRecord getPartitionShardMeta() {
    if (partitionShardMetaColumnFamily.get(partitionShardMetaDbKey) != null) {
      return partitionShardMetaValueType.unwrap(partitionShardMetaBuffer);
    }
    return null;
  }
}
