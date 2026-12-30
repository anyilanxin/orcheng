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
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;

/**
 * 受管目标分区全局分发状态实体（仅 1 分区维护）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class ManagedPartitionDistEntity extends UnpackedObject implements StoreValue {
  private final IntegerProperty partitionIdProp = new IntegerProperty(1, "PARTITION_ID", -1);
  private final LongProperty ackedDistSeqProp = new LongProperty(2, "ACKED_DIST_SEQ", 0L);
  private final BooleanProperty syncingProp = new BooleanProperty(3, "SYNCING", false);
  private final BooleanProperty awaitingScaleUpProp =
      new BooleanProperty(4, "AWAITING_SCALE_UP", false);

  public ManagedPartitionDistEntity() {
    super(4);
    // formatting:off
    declareProperty(partitionIdProp)
        .declareProperty(ackedDistSeqProp)
        .declareProperty(syncingProp)
        .declareProperty(awaitingScaleUpProp);
    // formatting:on
  }

  public int getPartitionId() {
    return partitionIdProp.getValue();
  }

  public ManagedPartitionDistEntity setPartitionId(final int partitionId) {
    partitionIdProp.setValue(partitionId);
    return this;
  }

  public long getAckedDistSeq() {
    return ackedDistSeqProp.getValue();
  }

  public ManagedPartitionDistEntity setAckedDistSeq(final long ackedDistSeq) {
    ackedDistSeqProp.setValue(ackedDistSeq);
    return this;
  }

  public boolean isSyncing() {
    return syncingProp.getValue();
  }

  public ManagedPartitionDistEntity setSyncing(final boolean syncing) {
    syncingProp.setValue(syncing);
    return this;
  }

  public boolean isAwaitingScaleUp() {
    return awaitingScaleUpProp.getValue();
  }

  public ManagedPartitionDistEntity setAwaitingScaleUp(final boolean awaitingScaleUp) {
    awaitingScaleUpProp.setValue(awaitingScaleUp);
    return this;
  }
}
