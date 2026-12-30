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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.variable.remove;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.*;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.variable.remove.VariableRemoveRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.value.StringValue;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class VariableRemoveRequestRecord extends UnifiedRecordValue<VariableRemoveRequestRecord>
    implements VariableRemoveRequestRecordValue {
  private final LongProperty processInstanceIdProp = new LongProperty(3, PROCESS_INSTANCE_ID, -1);
  private final LongProperty activityInstanceIdProp = new LongProperty(4, ACTIVITY_INSTANCE_ID, -1);
  private final LongProperty taskIdProp = new LongProperty(5, TASK_ID, -1);
  private final BooleanProperty removeAllProp = new BooleanProperty(1, "REMOVE_ALL", false);
  private final ArrayProperty<StringValue> removeVariableProp =
      new ArrayProperty<>(2, "REMOVE_VARIABLE", StringValue::new);

  public VariableRemoveRequestRecord() {
    super(5);
    declareProperty(processInstanceIdProp)
        .declareProperty(activityInstanceIdProp)
        .declareProperty(taskIdProp)
        .declareProperty(removeAllProp)
        .declareProperty(removeVariableProp);
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public VariableRemoveRequestRecord setProcessInstanceId(final long processInstanceId) {
    processInstanceIdProp.setValue(processInstanceId);
    return this;
  }

  @Override
  public long getActivityInstanceId() {
    return activityInstanceIdProp.getValue();
  }

  public VariableRemoveRequestRecord setActivityInstanceId(final long activityInstanceId) {
    activityInstanceIdProp.setValue(activityInstanceId);
    return this;
  }

  @Override
  public long getTaskId() {
    return taskIdProp.getValue();
  }

  public VariableRemoveRequestRecord setTaskId(final long taskId) {
    taskIdProp.setValue(taskId);
    return this;
  }

  @Override
  public boolean isRemoveAll() {
    return removeAllProp.getValue();
  }

  public VariableRemoveRequestRecord setRemoveAll(final boolean removeAll) {
    removeAllProp.setValue(removeAll);
    removeVariableProp.reset();
    return this;
  }

  /** 待移除变量名列表(原始数组访问,引擎处理器使用) */
  public ArrayProperty<StringValue> removeVariable() {
    return removeVariableProp;
  }

  @Override
  public List<String> getRemoveVariable() {
    return StreamSupport.stream(removeVariableProp.spliterator(), false)
        .map(v -> bufferAsString(v.getValue()))
        .collect(Collectors.toList());
  }

  public VariableRemoveRequestRecord setRemoveVariable(final List<String> removeVariable) {
    removeVariableProp.reset();
    if (removeVariable == null || removeVariable.isEmpty()) {
      return this;
    }
    for (final String name : removeVariable) {
      removeVariableProp.add().wrap(wrapString(name));
    }
    return this;
  }

  @Override
  protected VariableRemoveRequestRecord newRecord() {
    return new VariableRemoveRequestRecord();
  }
}
