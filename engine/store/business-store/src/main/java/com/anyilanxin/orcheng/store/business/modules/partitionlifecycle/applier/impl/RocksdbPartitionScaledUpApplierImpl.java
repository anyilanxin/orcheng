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
package com.anyilanxin.orcheng.store.business.modules.partitionlifecycle.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.partitionlifecycle.applier.RepositoryPartitionLifecycleApplier;

/**
 * 扩容/同步分区登记事件应用器（1 分区原子裁低冗余队列项、补插缺口并转正清除 {@code awaitingScaleUp}）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class RocksdbPartitionScaledUpApplierImpl
    implements RepositoryPartitionLifecycleApplier<PartitionLifecycleRecord> {
  private final MutableDistributeParallelRepository distribute;

  public RocksdbPartitionScaledUpApplierImpl(final BusinessRepository repository) {
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void applyState(final long key, final PartitionLifecycleRecord recordValue) {
    distribute.scaleUpPartition(recordValue.getPartitionId(), recordValue.getLastAppliedDistSeq());
  }

  @Override
  public PartitionLifecycleLifeCycle valueState() {
    return PartitionLifecycleLifeCycle.PARTITION_SCALED_UP;
  }
}
