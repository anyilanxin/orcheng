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

import java.util.List;

/**
 * 全局分发水位查询响应：含部署 1 分区最新分发序号及全部业务分区确认水位与记账队列积压统计。
 *
 * @param latestDistSeq 部署 1 分区当前已分配的最新全局分发序号
 * @param partitions 按 {@code partitionId} 升序排列的分区水位行（首行固定为部署 1 分区自身）
 * @author zxuanhong
 * @since 2026.12.0
 */
public record DistributionWatermarkVo(long latestDistSeq, List<PartitionWatermarkRow> partitions) {

  /**
   * 单个业务分区的分发水位与队列积压统计。
   *
   * @param partitionId 业务分区 id
   * @param ackedDistSeq 该分区已确认的全局分发序号
   * @param syncing 是否处于补齐同步中
   * @param pendingCount 记账队列待确认条数
   * @param headDistSeq 记账队列队首序号（队空为 -1）
   */
  public record PartitionWatermarkRow(
      int partitionId, long ackedDistSeq, boolean syncing, int pendingCount, long headDistSeq) {}
}
