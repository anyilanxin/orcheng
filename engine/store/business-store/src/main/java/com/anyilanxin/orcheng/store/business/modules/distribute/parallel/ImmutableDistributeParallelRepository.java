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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.List;

/**
 * 并行分发域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableDistributeParallelRepository extends ShardDataSplit {

  DistributeParallelRecord getDistribute(long key);

  boolean haveDistributeAck(final long key);

  /** 索引列族中该分发尚未确认（未 ACK、未判死）的目标分区集合；无条目时为空列表 */
  List<Integer> getDistributeRemainIndex(long key);

  void foreachRetriableDistribution(WaitDistributionVisitor visitor);

  void foreachRetriableDistributionAfter(WaitDistributionVisitor visitor);

  /** 1 分区当前已分配的最新全局分发序号（无记录返回 0L） */
  long getLatestDistSeq();

  /** 本分区在 GLOBAL_COLUMN_FAMILY 中已原子提交的全局分发水位（随引导快照携带，无记录返回 0L） */
  long getLastAppliedDistSeq();

  /** 按 {@code distSeq} 读取分发流水（缺失返回 null） */
  DistributeParallelRecord getLogEntry(long distSeq);

  /** 1 分区持久化的受管目标分区 id 升序列表 */
  List<Integer> getManagedPartitionIds();

  /** 查询单个受管分区状态（不存在返回 null） */
  ManagedPartitionState getManagedPartition(int partitionId);

  /** 读取目标分区有序分发队列队首（最小 distSeq；队空返回 null） */
  QueueHead getPartitionQueueHead(int partitionId);

  /** 统计目标分区有序分发队列积压条数与队首 distSeq（队空返回 {@code (0, -1L)}） */
  PartitionQueueStats getPartitionQueueStats(int partitionId);

  /** 判断队列中是否已存在 {@code (partitionId, distSeq)} */
  boolean hasQueueEntry(int partitionId, long distSeq);

  /** 获取全部非空目标分区队列的队首条目（供周期重推使用） */
  List<QueueHead> getAllPartitionQueueHeads();

  /** 计算仍包含指定分区且一旦摘除即归零的在途 {@code distributeId} 列表 */
  List<Long> findDistributionsBecomingEmptyOnRemove(int partitionId);

  /**
   * 计算 {@code DISTRIBUTE_LOG} 的安全 GC 水位： {@code min(minManagedAcked,
   * lastPersistedSnapshotDistSeq)}。
   */
  long computeSafeGcWatermark(long lastPersistedSnapshotDistSeq);

  /** 受管目标分区快照视图 */
  record ManagedPartitionState(int partitionId, long ackedDistSeq, boolean syncing) {}

  /** 目标分区队列队首快照视图 */
  record QueueHead(int partitionId, long distSeq, long distributeId, boolean catchUpOnly) {}

  /** 目标分区队列积压统计视图（队空时 {@code pendingCount=0, headDistSeq=-1L}） */
  record PartitionQueueStats(int pendingCount, long headDistSeq) {}

  @FunctionalInterface
  interface WaitDistributionVisitor {
    boolean visit(final long distributionKey, final DistributeParallelRecord distributeRecord);
  }
}
