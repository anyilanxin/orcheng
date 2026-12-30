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

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalStartEvaluateRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;

/** BPMN 2.0.2 条件开始事件后台评估命令 Record（游标经 record 的 batchOperationReference 传递，保持 O(1) 恒定大小）。 */
@AutoDeclareProperties
public final class ConditionalStartEvaluateRecord
    extends UnifiedRecordValue<ConditionalStartEvaluateRecord>
    implements ConditionalStartEvaluateRecordValue {
  private final LongProperty conditionalEvaluationIdProp =
      new LongProperty(1, "CONDITIONAL_EVALUATION_ID", -1);
  private final StringProperty tenantIdProp =
      new StringProperty(2, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final StringProperty processDefinitionKeyProp =
      new StringProperty(3, PROCESS_DEFINITION_KEY, "");
  private final DocumentProperty variablesProperty = new DocumentProperty(4, VARIABLES);

  public ConditionalStartEvaluateRecord() {
    super(4);
    declareProperty(conditionalEvaluationIdProp)
        .declareProperty(tenantIdProp)
        .declareProperty(processDefinitionKeyProp)
        .declareProperty(variablesProperty);
  }

  @Override
  public long getConditionalEvaluationId() {
    return conditionalEvaluationIdProp.getValue();
  }

  public ConditionalStartEvaluateRecord setConditionalEvaluationId(final long id) {
    conditionalEvaluationIdProp.setValue(id);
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

  public ConditionalStartEvaluateRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public ConditionalStartEvaluateRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public String getProcessDefinitionKey() {
    return bufferAsString(processDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getProcessDefinitionKeyBuffer() {
    return processDefinitionKeyProp.getValue();
  }

  public ConditionalStartEvaluateRecord setProcessDefinitionKey(final String processDefinitionKey) {
    if (processDefinitionKey != null) {
      processDefinitionKeyProp.setValue(wrapString(processDefinitionKey));
    }
    return this;
  }

  public ConditionalStartEvaluateRecord setProcessDefinitionKey(
      final DirectBuffer processDefinitionKey) {
    processDefinitionKeyProp.setValue(processDefinitionKey);
    return this;
  }

  @Override
  public Map<String, Object> getVariables() {
    return convertToMap(variablesProperty.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVariablesBuffer() {
    return variablesProperty.getValue();
  }

  public ConditionalStartEvaluateRecord setVariables(final DirectBuffer variables) {
    variablesProperty.setValue(variables);
    return this;
  }

  public ConditionalStartEvaluateRecord setVariables(final Map<String, Object> variables) {
    variablesProperty.setValue(wrapArray(convertToMsgPack(variables)));
    return this;
  }

  @Override
  protected ConditionalStartEvaluateRecord newRecord() {
    return new ConditionalStartEvaluateRecord();
  }
}
