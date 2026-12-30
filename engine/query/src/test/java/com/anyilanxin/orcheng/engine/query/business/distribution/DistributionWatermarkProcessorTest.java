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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkVo.PartitionWatermarkRow;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.PartitionQueueStats;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@link DistributionWatermarkProcessor} 单元测试：非部署 1 分区拒查、部署 1 分区返回自身行及受管分区水位与队列积压统计。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class DistributionWatermarkProcessorTest {

  private final DistributionWatermarkProcessor processor = new DistributionWatermarkProcessor();

  @Test
  void shouldRejectNonDeploymentPartition() {
    final var repo = mock(BusinessRepository.class);
    assertEquals(QueryTypes.DISTRIBUTION_WATERMARK, processor.type());
    assertThrows(
        IllegalArgumentException.class,
        () -> processor.process(repo, new DistributionWatermarkQueryVo(0)));
    assertThrows(
        IllegalArgumentException.class,
        () -> processor.process(repo, new DistributionWatermarkQueryVo(2)));
  }

  @Test
  void shouldReturnSelfRowAndSortedManagedPartitionRows() {
    final var repo = mock(BusinessRepository.class);
    final var distRepo = mock(MutableDistributeParallelRepository.class);
    when(repo.distributeParallelRepository()).thenReturn(distRepo);
    when(distRepo.getLatestDistSeq()).thenReturn(12L);
    when(distRepo.getManagedPartitionIds()).thenReturn(List.of(2, 3, 4));
    when(distRepo.getManagedPartition(2)).thenReturn(new ManagedPartitionState(2, 12L, false));
    when(distRepo.getPartitionQueueStats(2)).thenReturn(new PartitionQueueStats(0, -1L));
    when(distRepo.getManagedPartition(3)).thenReturn(new ManagedPartitionState(3, 9L, false));
    when(distRepo.getPartitionQueueStats(3)).thenReturn(new PartitionQueueStats(3, 10L));
    when(distRepo.getManagedPartition(4)).thenReturn(new ManagedPartitionState(4, 5L, true));
    when(distRepo.getPartitionQueueStats(4)).thenReturn(new PartitionQueueStats(7, 6L));

    final var vo =
        (DistributionWatermarkVo)
            processor.process(repo, new DistributionWatermarkQueryVo(Protocol.DEPLOYMENT_PARTITION));
    assertEquals(12L, vo.latestDistSeq());
    assertEquals(
        List.of(
            new PartitionWatermarkRow(1, 12L, false, 0, -1L),
            new PartitionWatermarkRow(2, 12L, false, 0, -1L),
            new PartitionWatermarkRow(3, 9L, false, 3, 10L),
            new PartitionWatermarkRow(4, 5L, true, 7, 6L)),
        vo.partitions());
  }
}
