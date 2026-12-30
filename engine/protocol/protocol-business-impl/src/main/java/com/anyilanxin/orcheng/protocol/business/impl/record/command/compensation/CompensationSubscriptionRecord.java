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
package com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;

/** BPMN 2.0.2 补偿订阅协议 Record。 */
@AutoDeclareProperties
public final class CompensationSubscriptionRecord
    extends UnifiedRecordValue<CompensationSubscriptionRecord>
    implements CompensationSubscriptionRecordValue {
  private final LongProperty compensationSubscriptionIdProp =
      new LongProperty(1, "COMPENSATION_SUBSCRIPTION_ID", -1);
  private final LongProperty processInstanceIdProp = new LongProperty(2, PROCESS_INSTANCE_ID, -1);
  private final LongProperty processDefinitionIdProp =
      new LongProperty(3, PROCESS_DEFINITION_ID, -1);
  private final StringProperty processDefinitionKeyProp =
      new StringProperty(4, PROCESS_DEFINITION_KEY, "");
  private final LongProperty scopeActivityInstanceIdProp =
      new LongProperty(5, "SCOPE_ACTIVITY_INSTANCE_ID", -1);
  private final LongProperty compensableActivityInstanceIdProp =
      new LongProperty(6, "COMPENSABLE_ACTIVITY_INSTANCE_ID", -1);
  private final StringProperty compensableActivityDefinitionKeyProp =
      new StringProperty(7, "COMPENSABLE_ACTIVITY_DEFINITION_KEY", "");
  private final StringProperty compensationHandlerIdProp =
      new StringProperty(8, "COMPENSATION_HANDLER_ID", "");
  private final EnumProperty<CompensationHandlerType> handlerTypeProp =
      new EnumProperty<>(
          9, "HANDLER_TYPE", CompensationHandlerType.class, CompensationHandlerType.UNKNOWN);
  private final LongProperty throwActivityInstanceIdProp =
      new LongProperty(10, "THROW_ACTIVITY_INSTANCE_ID", -1);
  private final LongProperty compensationActivityInstanceIdProp =
      new LongProperty(11, "COMPENSATION_ACTIVITY_INSTANCE_ID", -1);
  private final LongProperty completionSeqProp = new LongProperty(12, "COMPLETION_SEQ", 0);
  private final BooleanProperty waitForCompletionProp =
      new BooleanProperty(13, "WAIT_FOR_COMPLETION", true);
  private final DocumentProperty variablesProp = new DocumentProperty(14, VARIABLES);
  private final StringProperty tenantIdProp =
      new StringProperty(15, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final EnumProperty<CompensationSubscriptionLifeCycle> stateProp =
      new EnumProperty<>(
          16,
          "STATE",
          CompensationSubscriptionLifeCycle.class,
          CompensationSubscriptionLifeCycle.NULL_VAL);
  private final BooleanProperty cancelRollbackProp =
      new BooleanProperty(17, "CANCEL_ROLLBACK", false);

  public CompensationSubscriptionRecord() {
    super(17);
    declareProperty(compensationSubscriptionIdProp)
        .declareProperty(processInstanceIdProp)
        .declareProperty(processDefinitionIdProp)
        .declareProperty(processDefinitionKeyProp)
        .declareProperty(scopeActivityInstanceIdProp)
        .declareProperty(compensableActivityInstanceIdProp)
        .declareProperty(compensableActivityDefinitionKeyProp)
        .declareProperty(compensationHandlerIdProp)
        .declareProperty(handlerTypeProp)
        .declareProperty(throwActivityInstanceIdProp)
        .declareProperty(compensationActivityInstanceIdProp)
        .declareProperty(completionSeqProp)
        .declareProperty(waitForCompletionProp)
        .declareProperty(variablesProp)
        .declareProperty(tenantIdProp)
        .declareProperty(stateProp)
        .declareProperty(cancelRollbackProp);
  }

  public void cloneFrom(final CompensationSubscriptionRecord src) {
    setCompensationSubscriptionId(src.getCompensationSubscriptionId())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setScopeActivityInstanceId(src.getScopeActivityInstanceId())
        .setCompensableActivityInstanceId(src.getCompensableActivityInstanceId())
        .setCompensableActivityDefinitionKey(src.getCompensableActivityDefinitionKeyBuffer())
        .setCompensationHandlerId(src.getCompensationHandlerIdBuffer())
        .setHandlerType(src.getHandlerType())
        .setThrowActivityInstanceId(src.getThrowActivityInstanceId())
        .setCompensationActivityInstanceId(src.getCompensationActivityInstanceId())
        .setCompletionSeq(src.getCompletionSeq())
        .setWaitForCompletion(src.isWaitForCompletion())
        .setVariables(src.getVariablesBuffer())
        .setTenantId(src.getTenantIdBuffer())
        .setState(src.getState())
        .setCancelRollback(src.isCancelRollback());
  }

  @Override
  public long getCompensationSubscriptionId() {
    return compensationSubscriptionIdProp.getValue();
  }

  public CompensationSubscriptionRecord setCompensationSubscriptionId(final long id) {
    compensationSubscriptionIdProp.setValue(id);
    return this;
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public CompensationSubscriptionRecord setProcessInstanceId(final long id) {
    processInstanceIdProp.setValue(id);
    return this;
  }

  @Override
  public long getProcessDefinitionId() {
    return processDefinitionIdProp.getValue();
  }

  public CompensationSubscriptionRecord setProcessDefinitionId(final long id) {
    processDefinitionIdProp.setValue(id);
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

  public CompensationSubscriptionRecord setProcessDefinitionKey(final String key) {
    if (key != null) {
      processDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public CompensationSubscriptionRecord setProcessDefinitionKey(final DirectBuffer key) {
    processDefinitionKeyProp.setValue(key);
    return this;
  }

  @Override
  public long getScopeActivityInstanceId() {
    return scopeActivityInstanceIdProp.getValue();
  }

  public CompensationSubscriptionRecord setScopeActivityInstanceId(final long id) {
    scopeActivityInstanceIdProp.setValue(id);
    return this;
  }

  @Override
  public long getCompensableActivityInstanceId() {
    return compensableActivityInstanceIdProp.getValue();
  }

  public CompensationSubscriptionRecord setCompensableActivityInstanceId(final long id) {
    compensableActivityInstanceIdProp.setValue(id);
    return this;
  }

  @Override
  public String getCompensableActivityDefinitionKey() {
    return bufferAsString(compensableActivityDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getCompensableActivityDefinitionKeyBuffer() {
    return compensableActivityDefinitionKeyProp.getValue();
  }

  public CompensationSubscriptionRecord setCompensableActivityDefinitionKey(final String key) {
    if (key != null) {
      compensableActivityDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public CompensationSubscriptionRecord setCompensableActivityDefinitionKey(
      final DirectBuffer key) {
    compensableActivityDefinitionKeyProp.setValue(key);
    return this;
  }

  @Override
  public String getCompensationHandlerId() {
    return bufferAsString(compensationHandlerIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getCompensationHandlerIdBuffer() {
    return compensationHandlerIdProp.getValue();
  }

  public CompensationSubscriptionRecord setCompensationHandlerId(final String handlerId) {
    if (handlerId != null) {
      compensationHandlerIdProp.setValue(wrapString(handlerId));
    }
    return this;
  }

  public CompensationSubscriptionRecord setCompensationHandlerId(final DirectBuffer handlerId) {
    compensationHandlerIdProp.setValue(handlerId);
    return this;
  }

  @Override
  public CompensationHandlerType getHandlerType() {
    return handlerTypeProp.getValue();
  }

  public CompensationSubscriptionRecord setHandlerType(final CompensationHandlerType handlerType) {
    handlerTypeProp.setValue(handlerType);
    return this;
  }

  @Override
  public long getThrowActivityInstanceId() {
    return throwActivityInstanceIdProp.getValue();
  }

  public CompensationSubscriptionRecord setThrowActivityInstanceId(final long id) {
    throwActivityInstanceIdProp.setValue(id);
    return this;
  }

  @Override
  public long getCompensationActivityInstanceId() {
    return compensationActivityInstanceIdProp.getValue();
  }

  public CompensationSubscriptionRecord setCompensationActivityInstanceId(final long id) {
    compensationActivityInstanceIdProp.setValue(id);
    return this;
  }

  @Override
  public long getCompletionSeq() {
    return completionSeqProp.getValue();
  }

  public CompensationSubscriptionRecord setCompletionSeq(final long seq) {
    completionSeqProp.setValue(seq);
    return this;
  }

  @Override
  public boolean isWaitForCompletion() {
    return waitForCompletionProp.getValue();
  }

  public CompensationSubscriptionRecord setWaitForCompletion(final boolean waitForCompletion) {
    waitForCompletionProp.setValue(waitForCompletion);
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

  public CompensationSubscriptionRecord setVariables(final Map<String, Object> variables) {
    if (variables != null) {
      variablesProp.setValue(wrapArray(convertToMsgPack(variables)));
    }
    return this;
  }

  public CompensationSubscriptionRecord setVariables(final DirectBuffer variables) {
    variablesProp.setValue(variables);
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

  public CompensationSubscriptionRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public CompensationSubscriptionRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public CompensationSubscriptionLifeCycle getState() {
    return stateProp.getValue();
  }

  public CompensationSubscriptionRecord setState(final CompensationSubscriptionLifeCycle state) {
    stateProp.setValue(state);
    return this;
  }

  @Override
  public boolean isCancelRollback() {
    return cancelRollbackProp.getValue();
  }

  public CompensationSubscriptionRecord setCancelRollback(final boolean cancelRollback) {
    cancelRollbackProp.setValue(cancelRollback);
    return this;
  }

  @Override
  protected CompensationSubscriptionRecord newRecord() {
    return new CompensationSubscriptionRecord();
  }
}
