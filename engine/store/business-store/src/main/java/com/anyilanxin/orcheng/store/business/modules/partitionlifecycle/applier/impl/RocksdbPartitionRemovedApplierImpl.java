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
 * 缩容移除分区事件应用器（1 分区原子摘除受管分区、清队并从 {@code DISTRIBUTE_PARALLEL_INDEX} 移除该分区）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class RocksdbPartitionRemovedApplierImpl
    implements RepositoryPartitionLifecycleApplier<PartitionLifecycleRecord> {
  private final MutableDistributeParallelRepository distribute;

  public RocksdbPartitionRemovedApplierImpl(final BusinessRepository repository) {
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void applyState(final long key, final PartitionLifecycleRecord recordValue) {
    distribute.removeManagedPartition(recordValue.getPartitionId());
  }

  @Override
  public PartitionLifecycleLifeCycle valueState() {
    return PartitionLifecycleLifeCycle.PARTITION_REMOVED;
  }
}
