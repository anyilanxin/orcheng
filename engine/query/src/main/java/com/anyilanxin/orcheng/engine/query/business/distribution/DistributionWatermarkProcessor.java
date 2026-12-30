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
package com.anyilanxin.orcheng.engine.query.business.distribution;

import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkVo.PartitionWatermarkRow;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.PartitionQueueStats;
import java.util.ArrayList;
import java.util.List;

/**
 * 全局分发水位查询处理器（严格限定部署 1 分区执行）：返回 {@code latestDistSeq} 与按 {@code partitionId} 升序排列的分区水位列表（首行固定为部署 1
 * 分区自身，后续为受管非 1 分区及记账队列积压统计）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class DistributionWatermarkProcessor
    implements QueryProcessor<DistributionWatermarkQueryVo> {

  @Override
  public String type() {
    return QueryTypes.DISTRIBUTION_WATERMARK;
  }

  @Override
  public Class<DistributionWatermarkQueryVo> requestType() {
    return DistributionWatermarkQueryVo.class;
  }

  @Override
  public Object process(
      final BusinessRepository repository, final DistributionWatermarkQueryVo query) {
    if (query.partitionId() != Protocol.DEPLOYMENT_PARTITION) {
      throw new IllegalArgumentException(
          "全局分发水位查询仅允许路由部署分区 " + Protocol.DEPLOYMENT_PARTITION + ": " + query.partitionId());
    }
    final ImmutableDistributeParallelRepository repo = repository.distributeParallelRepository();
    final long latestDistSeq = repo.getLatestDistSeq();
    final List<Integer> managedIds = repo.getManagedPartitionIds();
    final List<PartitionWatermarkRow> rows = new ArrayList<>(managedIds.size() + 1);
    rows.add(
        new PartitionWatermarkRow(Protocol.DEPLOYMENT_PARTITION, latestDistSeq, false, 0, -1L));
    for (final Integer id : managedIds) {
      if (id == null || id <= 0 || id == Protocol.DEPLOYMENT_PARTITION) {
        continue;
      }
      final ManagedPartitionState state = repo.getManagedPartition(id);
      if (state == null) {
        throw new IllegalStateException("受管分区台账状态缺失: partitionId=" + id);
      }
      final PartitionQueueStats stats = repo.getPartitionQueueStats(id);
      rows.add(
          new PartitionWatermarkRow(
              id,
              state.ackedDistSeq(),
              state.syncing(),
              stats.pendingCount(),
              stats.headDistSeq()));
    }
    return new DistributionWatermarkVo(latestDistSeq, rows);
  }
}
