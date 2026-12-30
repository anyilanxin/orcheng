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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.applier.RepositoryDistributeParallelApplier;

/**
 * 全局分发水位推进事件应用器（目标分区原子提交业务事件后推进 {@code GLOBAL_DIST_WATERMARK}）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class RocksdbDistributeParallelWatermarkAdvancedApplierImpl
    implements RepositoryDistributeParallelApplier<DistributeParallelRecord> {
  private final MutableDistributeParallelRepository distribute;

  public RocksdbDistributeParallelWatermarkAdvancedApplierImpl(
      final BusinessRepository repository) {
    distribute = repository.distributeParallelRepository();
  }

  @Override
  public void applyState(final long key, final DistributeParallelRecord recordValue) {
    distribute.advanceWatermark(recordValue.getDistSeq());
  }

  @Override
  public DistributeParallelLifeCycle valueState() {
    return DistributeParallelLifeCycle.WATERMARK_ADVANCED;
  }
}
