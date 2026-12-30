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
package com.anyilanxin.orcheng.cluster.config;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.PartitionMetadata;
import java.util.HashSet;
import java.util.Set;

/**
 * 分区信息元数据：分区角色、成员与健康状态的聚合描述。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionInfoMetadata {
  private final PartitionMetadata metadata;
  private final Set<Integer> proxiedShardIds;
  private final int shardId;

  public PartitionInfoMetadata(final PartitionMetadata metadata, final int shardId) {
    this.metadata = metadata;
    this.shardId = shardId;
    proxiedShardIds = new HashSet<>();
  }

  public PartitionMetadata getMetadata() {
    return metadata;
  }

  public Set<Integer> getProxiedShardIds() {
    return proxiedShardIds;
  }

  public int getShardId() {
    return shardId;
  }

  public PartitionInfoMetadata addProxiedShardId(final int proxiedShardId) {
    proxiedShardIds.add(proxiedShardId);
    return this;
  }

  public PartitionInfoMetadata addProxiedShardIds(final Set<Integer> proxiedShardIds) {
    this.proxiedShardIds.clear();
    if (proxiedShardIds != null && !proxiedShardIds.isEmpty()) {
      this.proxiedShardIds.addAll(proxiedShardIds);
    }
    return this;
  }

  public PartitionId id() {
    return metadata.id();
  }
}
