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

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.PARTITION_SHARD_KEY;

import com.anyilanxin.orcheng.cluster.raft.metadata.PartitionBusinessMeta;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartition;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import tools.jackson.databind.ObjectMapper;

/**
 * 业务分片元数据工具：分区分片属性的解析与构造辅助。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessShardMetaUtils {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** 添加分片 */
  public static void addShardInfo(final int shardId, final RaftPartition raftPartition) {
    final PartitionShardMeta newResourceMeta = new PartitionShardMeta(shardId, Set.of());
    updateShardMeta(newResourceMeta, raftPartition);
  }

  /** 合并代理分片 */
  public static void mergeProxiedShards(
      final Set<Integer> proxiedShardIds, final RaftPartition raftPartition) {
    final PartitionShardMeta resourceMeta = getShardMeta(raftPartition);
    final Set<Integer> newProxiedShardIds = new HashSet<>(proxiedShardIds);
    final int shardId = resourceMeta.shardId();
    if (!resourceMeta.proxiedShardIds().isEmpty()) {
      newProxiedShardIds.addAll(resourceMeta.proxiedShardIds());
    }
    final PartitionShardMeta newResourceMeta = new PartitionShardMeta(shardId, newProxiedShardIds);
    updateShardMeta(newResourceMeta, raftPartition);
  }

  /** 移除代理分片 */
  public static void removeProxiedShards(
      final Set<Integer> proxiedShardIds, final RaftPartition raftPartition) {
    final PartitionShardMeta resourceMeta = getShardMeta(raftPartition);
    final Set<Integer> newProxiedShardIds = new HashSet<>();
    final int shardId = resourceMeta.shardId();
    if (!resourceMeta.proxiedShardIds().isEmpty()) {
      newProxiedShardIds.addAll(resourceMeta.proxiedShardIds());
    }
    newProxiedShardIds.removeAll(proxiedShardIds);
    final PartitionShardMeta newResourceMeta = new PartitionShardMeta(shardId, newProxiedShardIds);
    updateShardMeta(newResourceMeta, raftPartition);
  }

  /** 读取分区分片 */
  public static PartitionShardMeta getShardMeta(final Map<String, String> entries) {
    final String resourceMetaStr = entries.get(PARTITION_SHARD_KEY);
    if (StringUtils.isBlank(resourceMetaStr)) {
      return PartitionShardMeta.createDefault();
    }
    return MAPPER.readValue(resourceMetaStr, PartitionShardMeta.class);
  }

  /** 读取分区分片（本机 raft 投影读） */
  public static PartitionShardMeta getShardMeta(final RaftPartition raftPartition) {
    final String resourceMetaStr =
        raftPartition
            .businessMeta(RaftPartition.ReadMode.LEADER)
            .join()
            .entries()
            .get(PARTITION_SHARD_KEY);
    if (StringUtils.isBlank(resourceMetaStr)) {
      return PartitionShardMeta.createDefault();
    }
    return MAPPER.readValue(resourceMetaStr, PartitionShardMeta.class);
  }

  /** 更新分区分片（本机 raft 投影读 + 全量覆盖写） */
  public static void updateShardMeta(
      final PartitionShardMeta partitionShardMeta, final RaftPartition raftPartition) {
    final PartitionBusinessMeta partitionBusinessMeta =
        raftPartition.businessMeta(RaftPartition.ReadMode.LEADER).join();
    final Map<String, String> entries = new HashMap<>(partitionBusinessMeta.entries());
    entries.put(PARTITION_SHARD_KEY, MAPPER.writeValueAsString(partitionShardMeta));
    raftPartition.updateBusinessMeta(entries);
  }
}
