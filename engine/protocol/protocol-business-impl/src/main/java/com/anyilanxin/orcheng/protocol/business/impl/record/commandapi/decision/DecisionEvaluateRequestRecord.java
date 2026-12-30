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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VERSION_TAG;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision.DecisionEvaluateRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * 独立决策评估请求 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public final class DecisionEvaluateRequestRecord
    extends UnifiedRecordValue<DecisionEvaluateRequestRecord>
    implements DecisionEvaluateRequestRecordValue {

  private final LongProperty decisionDefinitionIdProp =
      new LongProperty(1, "DECISION_DEFINITION_ID", -1L);
  private final StringProperty decisionDefinitionKeyProp =
      new StringProperty(2, "DECISION_DEFINITION_KEY", "");
  private final IntegerProperty versionProp = new IntegerProperty(3, "VERSION", -1);
  private final StringProperty versionTagProp = new StringProperty(4, VERSION_TAG, "");
  private final StringProperty tenantIdProp =
      new StringProperty(5, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final DocumentProperty variablesProp = new DocumentProperty(6, VARIABLES);

  public DecisionEvaluateRequestRecord() {
    super(6);
    declareProperty(decisionDefinitionIdProp)
        .declareProperty(decisionDefinitionKeyProp)
        .declareProperty(versionProp)
        .declareProperty(versionTagProp)
        .declareProperty(tenantIdProp)
        .declareProperty(variablesProp);
  }

  @Override
  public long getDecisionDefinitionId() {
    return decisionDefinitionIdProp.getValue();
  }

  public DecisionEvaluateRequestRecord setDecisionDefinitionId(final long decisionDefinitionId) {
    decisionDefinitionIdProp.setValue(decisionDefinitionId);
    return this;
  }

  @Override
  public String getDecisionDefinitionKey() {
    return bufferAsString(decisionDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getDecisionDefinitionKeyBuffer() {
    return decisionDefinitionKeyProp.getValue();
  }

  public DecisionEvaluateRequestRecord setDecisionDefinitionKey(
      final String decisionDefinitionKey) {
    if (decisionDefinitionKey != null) {
      decisionDefinitionKeyProp.setValue(wrapString(decisionDefinitionKey));
    }
    return this;
  }

  public DecisionEvaluateRequestRecord setDecisionDefinitionKey(
      final DirectBuffer decisionDefinitionKey) {
    decisionDefinitionKeyProp.setValue(decisionDefinitionKey);
    return this;
  }

  @Override
  public int getVersion() {
    return versionProp.getValue();
  }

  public DecisionEvaluateRequestRecord setVersion(final int version) {
    versionProp.setValue(version);
    return this;
  }

  @Override
  public String getVersionTag() {
    return bufferAsString(versionTagProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVersionTagBuffer() {
    return versionTagProp.getValue();
  }

  public DecisionEvaluateRequestRecord setVersionTag(final String versionTag) {
    if (versionTag != null) {
      versionTagProp.setValue(wrapString(versionTag));
    }
    return this;
  }

  public DecisionEvaluateRequestRecord setVersionTag(final DirectBuffer versionTag) {
    versionTagProp.setValue(versionTag);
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

  public DecisionEvaluateRequestRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public DecisionEvaluateRequestRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public Map<String, Object> getVariables() {
    return convertToMap(variablesProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVariablesBuffer() {
    return variablesProp.getValue();
  }

  public DecisionEvaluateRequestRecord setVariables(final DirectBuffer variables) {
    variablesProp.setValue(variables);
    return this;
  }

  public DecisionEvaluateRequestRecord setVariables(final Map<String, Object> variables) {
    variablesProp.setValue(wrapArray(convertToMsgPack(variables)));
    return this;
  }

  @Override
  protected DecisionEvaluateRequestRecord newRecord() {
    return new DecisionEvaluateRequestRecord();
  }
}
