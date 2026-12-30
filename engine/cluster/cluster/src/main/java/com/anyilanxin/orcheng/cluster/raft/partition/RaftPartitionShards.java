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
package com.anyilanxin.orcheng.cluster.raft.partition;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import org.agrona.collections.IntHashSet;

/**
 * 分区分片视图：分区分片标识符与代理分片标识符（嵌记录 key 高位的发号空间）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface RaftPartitionShards {
  /** 分区分片标识符（本分区自有发号空间，key 高位嵌入、按号路由） */
  int getShardId();

  /** 代理分片标识符集合（本分区代管、可随再平衡捐赠迁出的发号空间） */
  IntHashSet getProxiedShardIds();

  PartitionId getPartitionId();
}
