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

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.SubscriptionTarget;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 信号事件订阅策略（支持 ACTIVITY / BOUNDARY_EVENT / EVENT_SUB_PROCESS）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class SignalSubscriptionHandler implements EventSubscriptionHandler {
  private final LogEventWriter writer;

  public SignalSubscriptionHandler(final LogEventWriter writer) {
    this.writer = writer;
  }

  @Override
  public boolean supports(final EventSubscriptionSpec spec) {
    return spec.isSignal();
  }

  @Override
  public Either<String, PreparedSubscription> prepare(
      final EventSubscriptionContext context, final EventSubscriptionSpec spec) {
    final BpmnSignal signal = spec.signal();
    final String signalName;
    if (signal.getSignalName() == null) {
      final Either<String, String> evaluated =
          signal.getSignalNameExpression().evaluateString(context.scriptContext());
      if (evaluated.isLeft()) {
        return Either.left(evaluated.getLeft());
      }
      signalName = evaluated.get();
    } else {
      signalName = signal.getSignalName();
    }
    if (signalName == null || signalName.isBlank()) {
      return Either.left("Catch event signal name must not be blank");
    }
    final SignalSubscriptionType subscriptionType = mapSubscriptionType(context.target());
    final ActivityContent owner = context.ownerContext();
    return Either.right(
        PreparedSubscription.deferred(
            () -> {
              final SignalSubscriptionRecord record =
                  new SignalSubscriptionRecord()
                      .setSignalName(signalName)
                      .setInterrupting(context.interrupting())
                      .setProcessDefinitionId(owner.getProcessDefinitionId())
                      .setProcessDefinitionKey(owner.getProcessDefinitionKeyBuffer())
                      .setProcessInstanceId(owner.getProcessInstanceId())
                      .setActivityInstanceId(owner.getActivityInstanceId())
                      .setActivityDefinitionKey(context.activityDefinitionKey())
                      .setSignalType(subscriptionType)
                      .setTenantId(owner.getTenantIdBuffer())
                      .setEventDefinitionIndex(context.eventDefinitionIndex())
                      .setSignalSubscriptionId(writer.nextShardKey(owner.getProcessInstanceId()));
              writer.addEvent(
                  record.getSignalSubscriptionId(),
                  SignalSubscriptionLifeCycle.CREATED,
                  owner.getRequestId(),
                  record);
            }));
  }

  private static SignalSubscriptionType mapSubscriptionType(final SubscriptionTarget target) {
    return switch (target) {
      case ACTIVITY -> SignalSubscriptionType.ACTIVITY;
      case BOUNDARY_EVENT -> SignalSubscriptionType.BOUNDARY_EVENT;
      case EVENT_SUB_PROCESS -> SignalSubscriptionType.EVENT_SUB_PROCESS;
    };
  }
}
