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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.evaluate.ConditionalEvaluateRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;

/** BPMN 2.0.2 条件开始事件外部评估请求 Record。 */
@AutoDeclareProperties
public class ConditionalEvaluateRequestRecord
    extends UnifiedRecordValue<ConditionalEvaluateRequestRecord>
    implements ConditionalEvaluateRequestRecordValue {
  private final StringProperty tenantIdProp =
      new StringProperty(1, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final StringProperty processDefinitionKeyProp =
      new StringProperty(2, PROCESS_DEFINITION_KEY, "");
  private final DocumentProperty variablesProperty = new DocumentProperty(3, VARIABLES);

  public ConditionalEvaluateRequestRecord() {
    super(3);
    declareProperty(tenantIdProp)
        .declareProperty(processDefinitionKeyProp)
        .declareProperty(variablesProperty);
  }

  @Override
  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public ConditionalEvaluateRequestRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public ConditionalEvaluateRequestRecord setTenantId(final DirectBuffer tenantId) {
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

  public ConditionalEvaluateRequestRecord setProcessDefinitionKey(
      final String processDefinitionKey) {
    if (processDefinitionKey != null) {
      processDefinitionKeyProp.setValue(wrapString(processDefinitionKey));
    }
    return this;
  }

  public ConditionalEvaluateRequestRecord setProcessDefinitionKey(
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

  public ConditionalEvaluateRequestRecord setVariables(final DirectBuffer variables) {
    variablesProperty.setValue(variables);
    return this;
  }

  public ConditionalEvaluateRequestRecord setVariables(final Map<String, Object> variables) {
    variablesProperty.setValue(wrapArray(convertToMsgPack(variables)));
    return this;
  }

  @Override
  protected ConditionalEvaluateRequestRecord newRecord() {
    return new ConditionalEvaluateRequestRecord();
  }
}
