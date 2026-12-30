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
package com.anyilanxin.orcheng.store.business.modules.conditional.record;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.core.types.StoreValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/** 条件事件订阅 Entity：ConditionalSubscriptionRecord 的落库映射。 */
@AutoDeclareProperties
public class ConditionalSubscriptionEntity extends UnpackedObject implements StoreValue {
  private final LongProperty conditionalSubscriptionIdProp =
      new LongProperty(1, "CONDITIONAL_SUBSCRIPTION_ID", -1);
  private final EnumProperty<ConditionalSubscriptionType> subscriptionTypeProp =
      new EnumProperty<>(
          2,
          "SUBSCRIPTION_TYPE",
          ConditionalSubscriptionType.class,
          ConditionalSubscriptionType.NULL);
  private final BooleanProperty interruptingProp = new BooleanProperty(3, "INTERRUPTING", true);
  private final BooleanProperty lastEvaluatedProp = new BooleanProperty(4, "LAST_EVALUATED", false);
  private final LongProperty processDefinitionIdProp =
      new LongProperty(5, PROCESS_DEFINITION_ID, -1);
  private final StringProperty processDefinitionKeyProp =
      new StringProperty(6, PROCESS_DEFINITION_KEY, "");
  private final LongProperty processInstanceIdProp = new LongProperty(7, PROCESS_INSTANCE_ID, -1);
  private final StringProperty activityDefinitionKeyProp =
      new StringProperty(8, ACTIVITY_DEFINITION_KEY, "");
  private final LongProperty activityInstanceIdProp = new LongProperty(9, ACTIVITY_INSTANCE_ID, -1);
  private final StringProperty conditionExpressionProp =
      new StringProperty(10, "CONDITION_EXPRESSION", "");
  private final StringProperty tenantIdProp =
      new StringProperty(11, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);
  private final IntegerProperty eventDefinitionIndexProp =
      new IntegerProperty(12, "EVENT_DEFINITION_INDEX", 0);

  public ConditionalSubscriptionEntity() {
    super(12);
    declareProperty(conditionalSubscriptionIdProp)
        .declareProperty(subscriptionTypeProp)
        .declareProperty(interruptingProp)
        .declareProperty(lastEvaluatedProp)
        .declareProperty(processDefinitionIdProp)
        .declareProperty(processDefinitionKeyProp)
        .declareProperty(processInstanceIdProp)
        .declareProperty(activityDefinitionKeyProp)
        .declareProperty(activityInstanceIdProp)
        .declareProperty(conditionExpressionProp)
        .declareProperty(tenantIdProp)
        .declareProperty(eventDefinitionIndexProp);
  }

  public void wrap(final ConditionalSubscriptionRecord record) {
    reset();
    setConditionalSubscriptionId(record.getConditionalSubscriptionId())
        .setSubscriptionType(record.getSubscriptionType())
        .setInterrupting(record.isInterrupting())
        .setLastEvaluated(record.isLastEvaluated())
        .setProcessDefinitionId(record.getProcessDefinitionId())
        .setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(record.getProcessInstanceId())
        .setActivityDefinitionKey(record.getActivityDefinitionKeyBuffer())
        .setActivityInstanceId(record.getActivityInstanceId())
        .setConditionExpression(record.getConditionExpressionBuffer())
        .setTenantId(record.getTenantIdBuffer())
        .setEventDefinitionIndex(record.getEventDefinitionIndex());
  }

  public ConditionalSubscriptionRecord unwrap(final ConditionalSubscriptionRecord record) {
    record.reset();
    return record
        .setConditionalSubscriptionId(getConditionalSubscriptionId())
        .setSubscriptionType(getSubscriptionType())
        .setInterrupting(isInterrupting())
        .setLastEvaluated(isLastEvaluated())
        .setProcessDefinitionId(getProcessDefinitionId())
        .setProcessDefinitionKey(getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(getProcessInstanceId())
        .setActivityDefinitionKey(getActivityDefinitionKeyBuffer())
        .setActivityInstanceId(getActivityInstanceId())
        .setConditionExpression(getConditionExpressionBuffer())
        .setTenantId(getTenantIdBuffer())
        .setEventDefinitionIndex(getEventDefinitionIndex());
  }

  public long getConditionalSubscriptionId() {
    return conditionalSubscriptionIdProp.getValue();
  }

  public ConditionalSubscriptionEntity setConditionalSubscriptionId(final long id) {
    conditionalSubscriptionIdProp.setValue(id);
    return this;
  }

  public ConditionalSubscriptionType getSubscriptionType() {
    return subscriptionTypeProp.getValue();
  }

  public ConditionalSubscriptionEntity setSubscriptionType(final ConditionalSubscriptionType type) {
    subscriptionTypeProp.setValue(type);
    return this;
  }

  public boolean isInterrupting() {
    return interruptingProp.getValue();
  }

  public ConditionalSubscriptionEntity setInterrupting(final boolean interrupting) {
    interruptingProp.setValue(interrupting);
    return this;
  }

  public boolean isLastEvaluated() {
    return lastEvaluatedProp.getValue();
  }

  public ConditionalSubscriptionEntity setLastEvaluated(final boolean lastEvaluated) {
    lastEvaluatedProp.setValue(lastEvaluated);
    return this;
  }

  public long getProcessDefinitionId() {
    return processDefinitionIdProp.getValue();
  }

  public ConditionalSubscriptionEntity setProcessDefinitionId(final long processDefinitionId) {
    processDefinitionIdProp.setValue(processDefinitionId);
    return this;
  }

  public String getProcessDefinitionKey() {
    return bufferAsString(processDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getProcessDefinitionKeyBuffer() {
    return processDefinitionKeyProp.getValue();
  }

  public ConditionalSubscriptionEntity setProcessDefinitionKey(final String key) {
    if (key != null) {
      processDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public ConditionalSubscriptionEntity setProcessDefinitionKey(final DirectBuffer key) {
    processDefinitionKeyProp.setValue(key);
    return this;
  }

  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public ConditionalSubscriptionEntity setProcessInstanceId(final long processInstanceId) {
    processInstanceIdProp.setValue(processInstanceId);
    return this;
  }

  public String getActivityDefinitionKey() {
    return bufferAsString(activityDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getActivityDefinitionKeyBuffer() {
    return activityDefinitionKeyProp.getValue();
  }

  public ConditionalSubscriptionEntity setActivityDefinitionKey(final String key) {
    if (key != null) {
      activityDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public ConditionalSubscriptionEntity setActivityDefinitionKey(final DirectBuffer key) {
    activityDefinitionKeyProp.setValue(key);
    return this;
  }

  public long getActivityInstanceId() {
    return activityInstanceIdProp.getValue();
  }

  public ConditionalSubscriptionEntity setActivityInstanceId(final long activityInstanceId) {
    activityInstanceIdProp.setValue(activityInstanceId);
    return this;
  }

  public String getConditionExpression() {
    return bufferAsString(conditionExpressionProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getConditionExpressionBuffer() {
    return conditionExpressionProp.getValue();
  }

  public ConditionalSubscriptionEntity setConditionExpression(final String expression) {
    if (expression != null) {
      conditionExpressionProp.setValue(wrapString(expression));
    }
    return this;
  }

  public ConditionalSubscriptionEntity setConditionExpression(final DirectBuffer expression) {
    conditionExpressionProp.setValue(expression);
    return this;
  }

  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public ConditionalSubscriptionEntity setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public ConditionalSubscriptionEntity setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  public int getEventDefinitionIndex() {
    return eventDefinitionIndexProp.getValue();
  }

  public ConditionalSubscriptionEntity setEventDefinitionIndex(final int eventDefinitionIndex) {
    eventDefinitionIndexProp.setValue(eventDefinitionIndex);
    return this;
  }
}
