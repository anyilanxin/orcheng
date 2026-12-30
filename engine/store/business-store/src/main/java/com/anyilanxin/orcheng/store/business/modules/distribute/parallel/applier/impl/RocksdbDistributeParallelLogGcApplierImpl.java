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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.RepositoryDistributeParallelApplier;

/**
 * 1 分区 DISTRIBUTE_LOG 安全裁剪事件应用器：经 Raft 事件在 Leader 与全部 Follower 确定性同步执行回收。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public class RocksdbDistributeParallelLogGcApplierImpl
    implements RepositoryDistributeParallelApplier<DistributeParallelRecord> {
  private final MutableDistributeParallelRepository distribute;

  public RocksdbDistributeParallelLogGcApplierImpl(final BusinessRepository repository) {
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void applyState(final long key, final DistributeParallelRecord recordValue) {
    final long safeWm = recordValue.getDistSeq();
    if (safeWm > 0L) {
      distribute.gcDistributeLog(safeWm);
    }
  }

  @Override
  public DistributeParallelLifeCycle valueState() {
    return DistributeParallelLifeCycle.DISTRIBUTE_LOG_GC;
  }
}
