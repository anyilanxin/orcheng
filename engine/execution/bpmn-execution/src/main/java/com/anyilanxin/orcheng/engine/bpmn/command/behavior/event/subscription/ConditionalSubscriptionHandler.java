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

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.SubscriptionTarget;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.utils.Either;
import java.util.function.BiConsumer;

/**
 * 条件事件订阅策略（支持 ACTIVITY / BOUNDARY_EVENT / EVENT_SUB_PROCESS，含激活期即刻求值与非中断边沿武装）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class ConditionalSubscriptionHandler implements EventSubscriptionHandler {
  private final LogEventWriter writer;
  private final BiConsumer<ActivityContent, EventSubscriptionContext> boundaryTrigger;
  private final BiConsumer<ActivityContent, BpmnStartEvent> eventSubProcessTrigger;

  public ConditionalSubscriptionHandler(
      final LogEventWriter writer,
      final BiConsumer<ActivityContent, EventSubscriptionContext> boundaryTrigger,
      final BiConsumer<ActivityContent, BpmnStartEvent> eventSubProcessTrigger) {
    this.writer = writer;
    this.boundaryTrigger = boundaryTrigger;
    this.eventSubProcessTrigger = eventSubProcessTrigger;
  }

  @Override
  public boolean supports(final EventSubscriptionSpec spec) {
    return spec.isConditional();
  }

  @Override
  public Either<String, PreparedSubscription> prepare(
      final EventSubscriptionContext context, final EventSubscriptionSpec spec) {
    final ScriptExpression condition = spec.condition();
    if (condition == null) {
      return Either.left("Catch event condition expression must not be null");
    }
    final Either<String, Boolean> evaluated =
        condition.evaluateConditionBoolean(context.scriptContext());
    if (evaluated.isLeft()) {
      return Either.left("Catch event condition expression failed: " + evaluated.getLeft());
    }
    final boolean matched = Boolean.TRUE.equals(evaluated.get());
    if (context.interrupting() && matched) {
      return Either.right(PreparedSubscription.immediateOnly());
    }
    final ConditionalSubscriptionType subscriptionType = mapSubscriptionType(context.target());
    final ActivityContent owner = context.ownerContext();
    return Either.right(
        PreparedSubscription.deferred(
            () -> {
              final ConditionalSubscriptionRecord record =
                  new ConditionalSubscriptionRecord()
                      .setConditionalSubscriptionId(
                          writer.nextShardKey(owner.getProcessInstanceId()))
                      .setSubscriptionType(subscriptionType)
                      .setInterrupting(context.interrupting())
                      .setLastEvaluated(matched)
                      .setProcessDefinitionId(owner.getProcessDefinitionId())
                      .setProcessDefinitionKey(owner.getProcessDefinitionKeyBuffer())
                      .setProcessInstanceId(owner.getProcessInstanceId())
                      .setActivityInstanceId(owner.getActivityInstanceId())
                      .setActivityDefinitionKey(context.activityDefinitionKey())
                      .setConditionExpression(condition.getSourceText())
                      .setTenantId(owner.getTenantIdBuffer())
                      .setEventDefinitionIndex(context.eventDefinitionIndex());
              writer.addEvent(
                  record.getConditionalSubscriptionId(),
                  ConditionalSubscriptionLifeCycle.CREATED,
                  owner.getRequestId(),
                  record);
              if (!context.interrupting() && matched) {
                if (context.target() == SubscriptionTarget.BOUNDARY_EVENT) {
                  boundaryTrigger.accept(owner, context);
                } else if (context.target() == SubscriptionTarget.EVENT_SUB_PROCESS
                    && context.catchEvent() instanceof final BpmnStartEvent startEvent) {
                  eventSubProcessTrigger.accept(owner, startEvent);
                }
              }
            }));
  }

  private static ConditionalSubscriptionType mapSubscriptionType(final SubscriptionTarget target) {
    return switch (target) {
      case ACTIVITY -> ConditionalSubscriptionType.ACTIVITY;
      case BOUNDARY_EVENT -> ConditionalSubscriptionType.BOUNDARY_EVENT;
      case EVENT_SUB_PROCESS -> ConditionalSubscriptionType.EVENT_SUB_PROCESS;
    };
  }
}
