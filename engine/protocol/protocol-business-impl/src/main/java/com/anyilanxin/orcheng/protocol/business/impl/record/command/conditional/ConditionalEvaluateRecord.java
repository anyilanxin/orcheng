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
package com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.value.StringValue;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.agrona.DirectBuffer;

/** BPMN 2.0.2 条件事件重评命令 Record。 */
@AutoDeclareProperties
public final class ConditionalEvaluateRecord extends UnifiedRecordValue<ConditionalEvaluateRecord>
    implements ConditionalEvaluateRecordValue {
  private final LongProperty processInstanceIdProp = new LongProperty(1, PROCESS_INSTANCE_ID, -1);
  private final LongProperty changedScopeIdProp = new LongProperty(2, "CHANGED_SCOPE_ID", -1);
  private final ArrayProperty<StringValue> changedVarKeysProp =
      new ArrayProperty<>(3, "CHANGED_VAR_KEYS", StringValue::new);
  private final StringProperty tenantIdProp =
      new StringProperty(4, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);

  public ConditionalEvaluateRecord() {
    super(4);
    declareProperty(processInstanceIdProp)
        .declareProperty(changedScopeIdProp)
        .declareProperty(changedVarKeysProp)
        .declareProperty(tenantIdProp);
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public ConditionalEvaluateRecord setProcessInstanceId(final long processInstanceId) {
    processInstanceIdProp.setValue(processInstanceId);
    return this;
  }

  @Override
  public long getChangedScopeId() {
    return changedScopeIdProp.getValue();
  }

  public ConditionalEvaluateRecord setChangedScopeId(final long changedScopeId) {
    changedScopeIdProp.setValue(changedScopeId);
    return this;
  }

  @Override
  public List<String> getChangedVarKeys() {
    final List<String> keys = new ArrayList<>();
    for (final StringValue value : changedVarKeysProp) {
      keys.add(bufferAsString(value.getValue()));
    }
    return keys;
  }

  public ArrayProperty<StringValue> changedVarKeys() {
    return changedVarKeysProp;
  }

  public ConditionalEvaluateRecord addChangedVarKey(final String varKey) {
    if (varKey != null && !varKey.isEmpty()) {
      changedVarKeysProp.add().wrap(varKey);
    }
    return this;
  }

  public ConditionalEvaluateRecord setChangedVarKeys(final Collection<String> varKeys) {
    changedVarKeysProp.reset();
    if (varKeys != null) {
      for (final String key : varKeys) {
        addChangedVarKey(key);
      }
    }
    return this;
  }

  @Override
  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public ConditionalEvaluateRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public ConditionalEvaluateRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  protected ConditionalEvaluateRecord newRecord() {
    return new ConditionalEvaluateRecord();
  }
}
