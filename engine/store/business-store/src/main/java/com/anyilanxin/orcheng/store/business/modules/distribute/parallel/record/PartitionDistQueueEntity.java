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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel.record;

import com.anyilanxin.orcheng.store.business.core.types.StoreValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;

/**
 * 按目标分区有序分发队列项实体（仅 1 分区维护）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionDistQueueEntity extends UnpackedObject implements StoreValue {
  private final LongProperty distributeIdProp = new LongProperty(1, "DISTRIBUTE_ID", -1L);
  private final BooleanProperty catchUpOnlyProp = new BooleanProperty(2, "CATCH_UP_ONLY", false);

  public PartitionDistQueueEntity() {
    super(2);
    // formatting:off
    declareProperty(distributeIdProp).declareProperty(catchUpOnlyProp);
    // formatting:on
  }

  public long getDistributeId() {
    return distributeIdProp.getValue();
  }

  public PartitionDistQueueEntity setDistributeId(final long distributeId) {
    distributeIdProp.setValue(distributeId);
    return this;
  }

  public boolean isCatchUpOnly() {
    return catchUpOnlyProp.getValue();
  }

  public PartitionDistQueueEntity setCatchUpOnly(final boolean catchUpOnly) {
    catchUpOnlyProp.setValue(catchUpOnly);
    return this;
  }
}
