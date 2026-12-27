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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.RepositoryDistributeParallelApplier;

/**
 * 扩容/同步分区登记事件应用器（1 分区原子登记受管集合并按 {@code catchUpOnly=true} 补插缺口流水）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class RocksdbDistributeParallelPartitionScaledUpApplierImpl
    implements RepositoryDistributeParallelApplier<DistributeParallelRecord> {
  private final MutableDistributeParallelRepository distribute;

  public RocksdbDistributeParallelPartitionScaledUpApplierImpl(
      final BusinessRepository repository) {
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void applyState(final long key, final DistributeParallelRecord recordValue) {
    distribute.scaleUpPartition(
        recordValue.getSyncPartitionId(), recordValue.getLastAppliedDistSeq());
  }

  @Override
  public DistributeParallelLifeCycle valueState() {
    return DistributeParallelLifeCycle.PARTITION_SCALED_UP;
  }
}
