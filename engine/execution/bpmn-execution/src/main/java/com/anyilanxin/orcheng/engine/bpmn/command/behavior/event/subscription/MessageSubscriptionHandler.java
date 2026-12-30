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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.SubscriptionTarget;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 消息事件订阅策略（支持 ACTIVITY / BOUNDARY_EVENT / EVENT_SUB_PROCESS）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class MessageSubscriptionHandler implements EventSubscriptionHandler {
  private final LogEventWriter writer;

  public MessageSubscriptionHandler(final LogEventWriter writer) {
    this.writer = writer;
  }

  @Override
  public boolean supports(final EventSubscriptionSpec spec) {
    return spec.isMessage();
  }

  @Override
  public Either<String, PreparedSubscription> prepare(
      final EventSubscriptionContext context, final EventSubscriptionSpec spec) {
    final BpmnMessage message = spec.message();
    final String messageName;
    if (message.getMessageName() == null) {
      final Either<String, String> evaluated =
          message.getMessageNameExpression().evaluateString(context.scriptContext());
      if (evaluated.isLeft()) {
        return Either.left(evaluated.getLeft());
      }
      messageName = evaluated.get();
    } else {
      messageName = message.getMessageName();
    }
    if (messageName == null || messageName.isBlank()) {
      return Either.left("Catch event message name must not be blank");
    }
    final Either<String, String> keyResult =
        message.getCorrelationKeyExpression().evaluateString(context.scriptContext());
    if (keyResult.isLeft()) {
      return Either.left(keyResult.getLeft());
    }
    final String correlationKey = keyResult.get();
    if (correlationKey == null
        || correlationKey.isBlank()
        || MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY.equals(correlationKey)) {
      return Either.left("Catch event correlation key must not be blank or default collector key");
    }
    final MessageSubscriptionType subscriptionType = mapSubscriptionType(context.target());
    final ActivityContent owner = context.ownerContext();
    return Either.right(
        PreparedSubscription.deferred(
            () -> {
              final MessageSubscriptionRecord record =
                  new MessageSubscriptionRecord()
                      .setMessageName(messageName)
                      .setProcessDefinitionId(owner.getProcessDefinitionId())
                      .setProcessDefinitionKey(owner.getProcessDefinitionKeyBuffer())
                      .setProcessInstanceId(owner.getProcessInstanceId())
                      .setActivityInstanceId(owner.getActivityInstanceId())
                      .setCorrelationKey(correlationKey)
                      .setInterrupting(context.interrupting())
                      .setActivityDefinitionKey(context.activityDefinitionKey())
                      .setMessageType(subscriptionType)
                      .setTenantId(owner.getTenantIdBuffer())
                      .setEventDefinitionIndex(context.eventDefinitionIndex())
                      .setMessageSubscriptionId(writer.nextShardKey(owner.getProcessInstanceId()));
              writer.addEvent(
                  record.getMessageSubscriptionId(),
                  MessageSubscriptionLifeCycle.CREATED,
                  owner.getRequestId(),
                  record);
            }));
  }

  private static MessageSubscriptionType mapSubscriptionType(final SubscriptionTarget target) {
    return switch (target) {
      case ACTIVITY -> MessageSubscriptionType.ACTIVITY;
      case BOUNDARY_EVENT -> MessageSubscriptionType.BOUNDARY_EVENT;
      case EVENT_SUB_PROCESS -> MessageSubscriptionType.EVENT_SUB_PROCESS;
    };
  }
}
