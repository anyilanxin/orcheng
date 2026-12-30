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
package com.anyilanxin.orcheng.store.business.modules.compensation.record;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.core.types.StoreValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/** 补偿订阅持久化实体（structpack，与 {@link CompensationSubscriptionRecord} 成对 wrap/unwrap）。 */
@AutoDeclareProperties
public final class CompensationSubscriptionEntity extends UnpackedObject implements StoreValue {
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

  public CompensationSubscriptionEntity() {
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

  public void wrap(final CompensationSubscriptionRecord record) {
    reset();
    compensationSubscriptionIdProp.setValue(record.getCompensationSubscriptionId());
    processInstanceIdProp.setValue(record.getProcessInstanceId());
    processDefinitionIdProp.setValue(record.getProcessDefinitionId());
    processDefinitionKeyProp.setValue(record.getProcessDefinitionKeyBuffer());
    scopeActivityInstanceIdProp.setValue(record.getScopeActivityInstanceId());
    compensableActivityInstanceIdProp.setValue(record.getCompensableActivityInstanceId());
    compensableActivityDefinitionKeyProp.setValue(
        record.getCompensableActivityDefinitionKeyBuffer());
    compensationHandlerIdProp.setValue(record.getCompensationHandlerIdBuffer());
    handlerTypeProp.setValue(record.getHandlerType());
    throwActivityInstanceIdProp.setValue(record.getThrowActivityInstanceId());
    compensationActivityInstanceIdProp.setValue(record.getCompensationActivityInstanceId());
    completionSeqProp.setValue(record.getCompletionSeq());
    waitForCompletionProp.setValue(record.isWaitForCompletion());
    variablesProp.setValue(record.getVariablesBuffer());
    tenantIdProp.setValue(record.getTenantIdBuffer());
    stateProp.setValue(record.getState());
    cancelRollbackProp.setValue(record.isCancelRollback());
  }

  public CompensationSubscriptionRecord unwrap(final CompensationSubscriptionRecord record) {
    record.reset();
    record
        .setCompensationSubscriptionId(compensationSubscriptionIdProp.getValue())
        .setProcessInstanceId(processInstanceIdProp.getValue())
        .setProcessDefinitionId(processDefinitionIdProp.getValue())
        .setProcessDefinitionKey(processDefinitionKeyProp.getValue())
        .setScopeActivityInstanceId(scopeActivityInstanceIdProp.getValue())
        .setCompensableActivityInstanceId(compensableActivityInstanceIdProp.getValue())
        .setCompensableActivityDefinitionKey(compensableActivityDefinitionKeyProp.getValue())
        .setCompensationHandlerId(compensationHandlerIdProp.getValue())
        .setHandlerType(handlerTypeProp.getValue())
        .setThrowActivityInstanceId(throwActivityInstanceIdProp.getValue())
        .setCompensationActivityInstanceId(compensationActivityInstanceIdProp.getValue())
        .setCompletionSeq(completionSeqProp.getValue())
        .setWaitForCompletion(waitForCompletionProp.getValue())
        .setVariables(variablesProp.getValue())
        .setTenantId(tenantIdProp.getValue())
        .setState(stateProp.getValue())
        .setCancelRollback(cancelRollbackProp.getValue());
    return record;
  }

  public long getCompensationSubscriptionId() {
    return compensationSubscriptionIdProp.getValue();
  }

  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public long getScopeActivityInstanceId() {
    return scopeActivityInstanceIdProp.getValue();
  }

  public long getCompletionSeq() {
    return completionSeqProp.getValue();
  }

  public long getCompensationActivityInstanceId() {
    return compensationActivityInstanceIdProp.getValue();
  }

  public CompensationSubscriptionLifeCycle getState() {
    return stateProp.getValue();
  }

  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public void setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
  }
}
