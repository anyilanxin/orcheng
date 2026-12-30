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

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.ACTIVITY_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_DEFINITION_KEY;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.PROCESS_INSTANCE_ID;
import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.EnumProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/** BPMN 2.0.2 条件订阅 Record。 */
@AutoDeclareProperties
public final class ConditionalSubscriptionRecord
    extends UnifiedRecordValue<ConditionalSubscriptionRecord>
    implements ConditionalSubscriptionRecordValue {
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

  public ConditionalSubscriptionRecord() {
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

  public void cloneFrom(final ConditionalSubscriptionRecord src) {
    setConditionalSubscriptionId(src.getConditionalSubscriptionId())
        .setSubscriptionType(src.getSubscriptionType())
        .setInterrupting(src.isInterrupting())
        .setLastEvaluated(src.isLastEvaluated())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setActivityInstanceId(src.getActivityInstanceId())
        .setConditionExpression(src.getConditionExpressionBuffer())
        .setTenantId(src.getTenantIdBuffer())
        .setEventDefinitionIndex(src.getEventDefinitionIndex());
  }

  @Override
  public long getConditionalSubscriptionId() {
    return conditionalSubscriptionIdProp.getValue();
  }

  public ConditionalSubscriptionRecord setConditionalSubscriptionId(final long id) {
    conditionalSubscriptionIdProp.setValue(id);
    return this;
  }

  @Override
  public ConditionalSubscriptionType getSubscriptionType() {
    return subscriptionTypeProp.getValue();
  }

  public ConditionalSubscriptionRecord setSubscriptionType(final ConditionalSubscriptionType type) {
    subscriptionTypeProp.setValue(type);
    return this;
  }

  @Override
  public boolean isInterrupting() {
    return interruptingProp.getValue();
  }

  public ConditionalSubscriptionRecord setInterrupting(final boolean interrupting) {
    interruptingProp.setValue(interrupting);
    return this;
  }

  @Override
  public boolean isLastEvaluated() {
    return lastEvaluatedProp.getValue();
  }

  public ConditionalSubscriptionRecord setLastEvaluated(final boolean lastEvaluated) {
    lastEvaluatedProp.setValue(lastEvaluated);
    return this;
  }

  @Override
  public long getProcessDefinitionId() {
    return processDefinitionIdProp.getValue();
  }

  public ConditionalSubscriptionRecord setProcessDefinitionId(final long processDefinitionId) {
    processDefinitionIdProp.setValue(processDefinitionId);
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

  public ConditionalSubscriptionRecord setProcessDefinitionKey(final String key) {
    if (key != null) {
      processDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public ConditionalSubscriptionRecord setProcessDefinitionKey(final DirectBuffer key) {
    processDefinitionKeyProp.setValue(key);
    return this;
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceIdProp.getValue();
  }

  public ConditionalSubscriptionRecord setProcessInstanceId(final long processInstanceId) {
    processInstanceIdProp.setValue(processInstanceId);
    return this;
  }

  @Override
  public String getActivityDefinitionKey() {
    return bufferAsString(activityDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getActivityDefinitionKeyBuffer() {
    return activityDefinitionKeyProp.getValue();
  }

  public ConditionalSubscriptionRecord setActivityDefinitionKey(final String key) {
    if (key != null) {
      activityDefinitionKeyProp.setValue(wrapString(key));
    }
    return this;
  }

  public ConditionalSubscriptionRecord setActivityDefinitionKey(final DirectBuffer key) {
    activityDefinitionKeyProp.setValue(key);
    return this;
  }

  @Override
  public long getActivityInstanceId() {
    return activityInstanceIdProp.getValue();
  }

  public ConditionalSubscriptionRecord setActivityInstanceId(final long activityInstanceId) {
    activityInstanceIdProp.setValue(activityInstanceId);
    return this;
  }

  @Override
  public String getConditionExpression() {
    return bufferAsString(conditionExpressionProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getConditionExpressionBuffer() {
    return conditionExpressionProp.getValue();
  }

  public ConditionalSubscriptionRecord setConditionExpression(final String expression) {
    if (expression != null) {
      conditionExpressionProp.setValue(wrapString(expression));
    }
    return this;
  }

  public ConditionalSubscriptionRecord setConditionExpression(final DirectBuffer expression) {
    conditionExpressionProp.setValue(expression);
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

  public ConditionalSubscriptionRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public ConditionalSubscriptionRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public int getEventDefinitionIndex() {
    return eventDefinitionIndexProp.getValue();
  }

  public ConditionalSubscriptionRecord setEventDefinitionIndex(final int eventDefinitionIndex) {
    eventDefinitionIndexProp.setValue(eventDefinitionIndex);
    return this;
  }

  @Override
  protected ConditionalSubscriptionRecord newRecord() {
    return new ConditionalSubscriptionRecord();
  }
}
