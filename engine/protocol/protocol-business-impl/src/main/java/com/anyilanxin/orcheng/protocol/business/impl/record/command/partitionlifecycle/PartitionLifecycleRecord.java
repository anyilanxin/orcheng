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
package com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.LIFE_CYCLE;

import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * 分区生命周期独立命令域精简 Record（5 字段，彻底与并行分发胖 Record 解耦）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@AutoDeclareProperties
public class PartitionLifecycleRecord extends UnifiedRecordValue<PartitionLifecycleRecord>
    implements PartitionLifecycleRecordValue {
  private final IntegerProperty partitionIdProp = new IntegerProperty(1, "PARTITION_ID", -1);
  private final ArrayProperty<IntegerValue> partitionIdsProp =
      new ArrayProperty<>(2, "PARTITION_IDS", IntegerValue::new);
  private final LongProperty lastAppliedDistSeqProp =
      new LongProperty(3, "LAST_APPLIED_DIST_SEQ", 0L);
  private final BooleanProperty scaleUpPreRegisterProp =
      new BooleanProperty(4, "SCALE_UP_PRE_REGISTER", false);
  private final EnumProperty<PartitionLifecycleLifeCycle> lifeCycleProp =
      new EnumProperty<>(
          5, LIFE_CYCLE, PartitionLifecycleLifeCycle.class, PartitionLifecycleLifeCycle.NULL_VAL);

  public PartitionLifecycleRecord() {
    super(5);
    declareProperty(partitionIdProp)
        .declareProperty(partitionIdsProp)
        .declareProperty(lastAppliedDistSeqProp)
        .declareProperty(scaleUpPreRegisterProp)
        .declareProperty(lifeCycleProp);
  }

  @Override
  public int getPartitionId() {
    return partitionIdProp.getValue();
  }

  public PartitionLifecycleRecord setPartitionId(final int partitionId) {
    partitionIdProp.setValue(partitionId);
    return this;
  }

  @Override
  public List<Integer> getPartitionIds() {
    return StreamSupport.stream(partitionIdsProp.spliterator(), false)
        .map(IntegerValue::getValue)
        .collect(Collectors.toList());
  }

  public PartitionLifecycleRecord setPartitionIds(final List<Integer> partitionIds) {
    partitionIdsProp.reset();
    if (partitionIds != null) {
      final List<Integer> sorted = new ArrayList<>(partitionIds);
      sorted.sort(Integer::compareTo);
      for (final Integer id : sorted) {
        if (id != null) {
          partitionIdsProp.add().setValue(id);
        }
      }
    }
    return this;
  }

  @Override
  public long getLastAppliedDistSeq() {
    return lastAppliedDistSeqProp.getValue();
  }

  public PartitionLifecycleRecord setLastAppliedDistSeq(final long lastAppliedDistSeq) {
    lastAppliedDistSeqProp.setValue(lastAppliedDistSeq);
    return this;
  }

  @Override
  public boolean isScaleUpPreRegister() {
    return scaleUpPreRegisterProp.getValue();
  }

  public PartitionLifecycleRecord setScaleUpPreRegister(final boolean scaleUpPreRegister) {
    scaleUpPreRegisterProp.setValue(scaleUpPreRegister);
    return this;
  }

  @Override
  public PartitionLifecycleLifeCycle getLifeCycle() {
    return lifeCycleProp.getValue();
  }

  public PartitionLifecycleRecord setLifeCycle(final PartitionLifecycleLifeCycle lifeCycle) {
    lifeCycleProp.setValue(lifeCycle);
    return this;
  }

  @Override
  protected PartitionLifecycleRecord newRecord() {
    return new PartitionLifecycleRecord();
  }
}
