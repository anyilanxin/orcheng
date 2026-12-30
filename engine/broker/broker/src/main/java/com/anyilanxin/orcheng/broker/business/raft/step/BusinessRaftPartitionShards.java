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
package com.anyilanxin.orcheng.broker.business.raft.step;

import static com.anyilanxin.orcheng.cluster.config.BusinessShardMetaUtils.getShardMeta;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.PartitionShardMeta;
import com.anyilanxin.orcheng.cluster.raft.RaftBusinessMetaListener;
import com.anyilanxin.orcheng.cluster.raft.RaftServer;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.agrona.collections.IntHashSet;

/**
 * 业务分区分片
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessRaftPartitionShards implements RaftPartitionShards, RaftBusinessMetaListener {
  private final IntHashSet proxiedShardIds = new IntHashSet();
  private int shardId = 0;
  private final AtomicBoolean enable = new AtomicBoolean(false);
  private final Supplier<PartitionId> partitionId;

  public BusinessRaftPartitionShards(final Supplier<PartitionId> partitionId) {
    this.partitionId = partitionId;
  }

  @Override
  public void onStarted(
      final PartitionId partitionId,
      final Map<String, String> entries,
      final long currentTerm,
      final RaftServer.Role role) {
    enable.set(false);
    proxiedShardIds.clear();
    shardId = 0;
  }

  @Override
  public void onCompleted(
      final PartitionId partitionId,
      final Map<String, String> entries,
      final long currentTerm,
      final RaftServer.Role role) {
    final PartitionShardMeta resourceMeta = getShardMeta(entries);
    shardId = resourceMeta.shardId();
    proxiedShardIds.addAll(resourceMeta.proxiedShardIds());
    enable.set(true);
  }

  @Override
  public int getShardId() {
    if (!enable.get()) {
      throw new RuntimeException("当前资源不可用");
    }
    if (shardId == 0) {
      throw new RuntimeException("当前资源不可用");
    }
    return shardId;
  }

  @Override
  public IntHashSet getProxiedShardIds() {
    if (!enable.get()) {
      throw new RuntimeException("当前资源不可用");
    }
    return proxiedShardIds;
  }

  @Override
  public PartitionId getPartitionId() {
    return partitionId.get();
  }
}
