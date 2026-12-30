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

import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Timer;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.SubscriptionTarget;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 定时事件订阅策略（支持 ACTIVITY / BOUNDARY_EVENT / EVENT_SUB_PROCESS）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class TimerSubscriptionHandler implements EventSubscriptionHandler {
  @FunctionalInterface
  public interface TimerSubscriber {
    void subscribe(
        com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement.TimerProperties props,
        boolean interrupting,
        long activityInstanceId,
        long processInstanceId,
        long processDefinitionId,
        org.agrona.DirectBuffer processDefinitionKey,
        String activityDefinitionKey,
        org.agrona.DirectBuffer tenantId,
        Timer timer,
        TimerElementType timerElementType,
        int eventDefinitionIndex);
  }

  private final TimerSubscriber subscriber;

  public TimerSubscriptionHandler(final TimerSubscriber subscriber) {
    this.subscriber = subscriber;
  }

  @Override
  public boolean supports(final EventSubscriptionSpec spec) {
    return spec.isTimer();
  }

  @Override
  public Either<String, PreparedSubscription> prepare(
      final EventSubscriptionContext context, final EventSubscriptionSpec spec) {
    final Either<String, Timer> evaluated =
        spec.timerProperties().getTimerFactory().apply(context.scriptContext());
    if (evaluated.isLeft()) {
      return Either.left(evaluated.getLeft());
    }
    final Timer evaluatedTimer = evaluated.get();
    final TimerElementType elementType = mapElementType(context.target());
    final ActivityContent owner = context.ownerContext();
    return Either.right(
        PreparedSubscription.deferred(
            () ->
                subscriber.subscribe(
                    spec.timerProperties(),
                    context.interrupting(),
                    owner.getActivityInstanceId(),
                    owner.getProcessInstanceId(),
                    owner.getProcessDefinitionId(),
                    owner.getProcessDefinitionKeyBuffer(),
                    context.activityDefinitionKey(),
                    owner.getTenantIdBuffer(),
                    evaluatedTimer,
                    elementType,
                    context.eventDefinitionIndex())));
  }

  private static TimerElementType mapElementType(final SubscriptionTarget target) {
    return switch (target) {
      case ACTIVITY -> TimerElementType.ACTIVITY;
      case BOUNDARY_EVENT -> TimerElementType.BOUNDARY_EVENT;
      case EVENT_SUB_PROCESS -> TimerElementType.EVENT_SUB_PROCESS;
    };
  }
}
