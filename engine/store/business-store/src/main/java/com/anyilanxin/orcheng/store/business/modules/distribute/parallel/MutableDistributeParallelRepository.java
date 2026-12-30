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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import java.util.List;

/**
 * 并行分发域可写仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface MutableDistributeParallelRepository extends ImmutableDistributeParallelRepository {
  void save(long key, DistributeParallelRecord record);

  /** 原子写入分发记录、递增序列、1 分区水位、分发流水、受管集合及各目标分区队列（distSeq <= 0 退化为旧 save）。 */
  void saveWithSequence(long key, DistributeParallelRecord record);

  void update(long key, DistributeParallelRecord record);

  void removeDistribute(long key);

  void ackDistribute(long key, int currentDistributeIndex);

  /** 出队并单调推进受管分区水位；非 catchUpOnly 时同时摘除 {@code DISTRIBUTE_PARALLEL_INDEX}。 */
  void ackDistributeWithQueue(long key, int partitionId, long distSeq, boolean catchUpOnly);

  /** 单调推进本分区 {@code GLOBAL_DIST_WATERMARK}（Raft 事件回放确定性保证）。 */
  void advanceWatermark(long distSeq);

  /**
   * 登记/转正受管分区：
   *
   * <ol>
   *   <li>删除队列中 {@code distSeq <= effectiveAcked} 的冗余项并对 {@code !catchUpOnly} 条目同步 {@link
   *       #ackDistribute} 解阶段一屏障；
   *   <li>核验并按 {@code catchUpOnly=true} 补插 {@code (effectiveAcked, latestDistSeq]} 缺口（保留已入队条目及原
   *       {@code catchUpOnly} 标志）；缺失流水立即抛 {@link IllegalStateException}；
   *   <li>推进 {@code ackedDistSeq = effectiveAcked} 并清除 {@code awaitingScaleUp = false}。
   * </ol>
   */
  void scaleUpPartition(int partitionId, long snapDistSeq);

  /** 缩容移除受管分区：摘除受管记录、清空其分发队列、并从 {@code DISTRIBUTE_PARALLEL_INDEX} 移除该分区。 */
  void removeManagedPartition(int partitionId);

  /**
   * 幂等批量预登记受管业务分区（忽略 {@code <= 0} 或分区 1 自身；已有已转正分区不覆盖/不回退水位； 若 {@code latest > 0} 且历史流水完整则按 {@code
   * catchUpOnly=true} 补队；若首段流水已被 GC 则保持 {@code acked=0, syncing=true} 并打印 ERROR，严禁伪造 {@code
   * acked=latest}）。
   */
  default void registerManagedPartitions(final List<Integer> partitionIds) {
    registerManagedPartitions(partitionIds, false);
  }

  /**
   * 幂等批量登记受管业务分区（「只要登记存在即记账」）：
   *
   * <ul>
   *   <li>{@code scaleUpPreRegister == true}：对未知分区写入 {@code acked=0, syncing=true,
   *       awaitingScaleUp=true}（不补插旧 {@code 1..latest}，但立即纳入后续新分发记账与 GC 下界）；已有分区不降级、不覆盖。
   *   <li>{@code scaleUpPreRegister == false}：正式登记/转正（已有非等待态分区幂等跳过；滞留的 {@code awaitingScaleUp=true}
   *       分区升级为正式受管分区并补齐缺失历史）。
   * </ul>
   */
  void registerManagedPartitions(List<Integer> partitionIds, boolean scaleUpPreRegister);

  /** 删除 {@code DISTRIBUTE_LOG} 中 {@code distSeq <= gcWatermark} 的条目，返回删除数量。 */
  int gcDistributeLog(long gcWatermark);
}
