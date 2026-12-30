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
package com.anyilanxin.orcheng.protocol.admin.impl.record.command.common;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.common.PartitionRegisterRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.agrona.DirectBuffer;

/**
 * 业务分区受管台账登记命令记录（目标固定为 1 分区 Leader）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class PartitionRegisterRecord extends UnifiedRecordValue<PartitionRegisterRecord>
    implements PartitionRegisterRecordValue {
  private final EnumProperty<PartitionType> partitionTypeProp =
      new EnumProperty<>(1, "PARTITION_TYPE", PartitionType.class, PartitionType.BUSINESS);
  private final EnumProperty<PartitionExecutionType> executionTypeProp =
      new EnumProperty<>(
          2,
          "EXECUTION_TYPE",
          PartitionExecutionType.class,
          PartitionExecutionType.PARTITION_REGISTER);
  private final StringProperty executionMemberIdProp =
      new StringProperty(3, "EXECUTION_MEMBER_ID", "");
  private final StringProperty partitionGroupProp = new StringProperty(4, "PARTITION_GROUP", "");
  private final IntegerProperty partitionIdProp = new IntegerProperty(5, "PARTITION_ID", 1);
  private final ArrayProperty<IntegerValue> registeredPartitionIdsProp =
      new ArrayProperty<>(6, "REGISTERED_PARTITION_IDS", IntegerValue::new);
  private final LongProperty dispatchPlanIdProp = new LongProperty(7, "DISPATCH_PLAN_ID", -1);
  private final LongProperty dispatchPlanExecutionIdProp =
      new LongProperty(8, "DISPATCH_PLAN_EXECUTION_ID", -1);
  private final BooleanProperty scaleUpPreRegisterProp =
      new BooleanProperty(9, "SCALE_UP_PRE_REGISTER", false);

  public PartitionRegisterRecord() {
    super(9);
    // formatting:off
    declareProperty(partitionTypeProp)
      .declareProperty(executionTypeProp)
      .declareProperty(executionMemberIdProp)
      .declareProperty(partitionGroupProp)
      .declareProperty(partitionIdProp)
      .declareProperty(registeredPartitionIdsProp)
      .declareProperty(dispatchPlanIdProp)
      .declareProperty(dispatchPlanExecutionIdProp)
      .declareProperty(scaleUpPreRegisterProp);
    // formatting:on
  }

  @Override
  public long getDispatchPlanId() {
    return dispatchPlanIdProp.getValue();
  }

  public PartitionRegisterRecord setDispatchPlanId(final long dispatchPlanId) {
    dispatchPlanIdProp.setValue(dispatchPlanId);
    return this;
  }

  @Override
  public long getDispatchPlanExecutionId() {
    return dispatchPlanExecutionIdProp.getValue();
  }

  public PartitionRegisterRecord setDispatchPlanExecutionId(final long dispatchPlanExecutionId) {
    dispatchPlanExecutionIdProp.setValue(dispatchPlanExecutionId);
    return this;
  }

  @Override
  public PartitionType getPartitionType() {
    return partitionTypeProp.getValue();
  }

  public PartitionRegisterRecord setPartitionType(final PartitionType partitionType) {
    partitionTypeProp.setValue(partitionType);
    return this;
  }

  @Override
  public PartitionExecutionType getExecutionType() {
    return executionTypeProp.getValue();
  }

  public PartitionRegisterRecord setExecutionType(final PartitionExecutionType executionType) {
    executionTypeProp.setValue(executionType);
    return this;
  }

  @Override
  public String executionMemberId() {
    return bufferAsString(executionMemberIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer executionMemberIdBuffer() {
    return executionMemberIdProp.getValue();
  }

  public PartitionRegisterRecord setExecutionMemberId(final String executionMemberId) {
    if (executionMemberId != null) {
      executionMemberIdProp.setValue(wrapString(executionMemberId));
    }
    return this;
  }

  public PartitionRegisterRecord setExecutionMemberId(final DirectBuffer executionMemberId) {
    executionMemberIdProp.setValue(executionMemberId);
    return this;
  }

  @Override
  public String getPartitionGroup() {
    return bufferAsString(partitionGroupProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getPartitionGroupBuffer() {
    return partitionGroupProp.getValue();
  }

  public PartitionRegisterRecord setPartitionGroup(final String partitionGroup) {
    if (partitionGroup != null) {
      partitionGroupProp.setValue(wrapString(partitionGroup));
    }
    return this;
  }

  public PartitionRegisterRecord setPartitionGroup(final DirectBuffer partitionGroup) {
    partitionGroupProp.setValue(partitionGroup);
    return this;
  }

  @Override
  public int getPartitionId() {
    return partitionIdProp.getValue();
  }

  public PartitionRegisterRecord setPartitionId(final int partitionId) {
    partitionIdProp.setValue(partitionId);
    return this;
  }

  @Override
  public List<Integer> getRegisteredPartitionIds() {
    return StreamSupport.stream(registeredPartitionIdsProp.spliterator(), false)
        .map(IntegerValue::getValue)
        .collect(Collectors.toList());
  }

  public PartitionRegisterRecord setRegisteredPartitionIds(final List<Integer> partitionIds) {
    registeredPartitionIdsProp.reset();
    if (partitionIds != null) {
      final List<Integer> sorted = new ArrayList<>(partitionIds);
      sorted.sort(Integer::compareTo);
      for (final Integer id : sorted) {
        registeredPartitionIdsProp.add().setValue(id);
      }
    }
    return this;
  }

  @Override
  public boolean isScaleUpPreRegister() {
    return scaleUpPreRegisterProp.getValue();
  }

  public PartitionRegisterRecord setScaleUpPreRegister(final boolean scaleUpPreRegister) {
    scaleUpPreRegisterProp.setValue(scaleUpPreRegister);
    return this;
  }

  public PartitionRegisterRecord fromPartitionId(final PartitionId partitionId) {
    partitionIdProp.setValue(partitionId.id());
    partitionGroupProp.setValue(partitionId.group());
    return this;
  }

  public PartitionId toPartitionId() {
    return PartitionId.from(getPartitionGroup(), getPartitionId());
  }

  @Override
  protected PartitionRegisterRecord newRecord() {
    return new PartitionRegisterRecord();
  }
}
