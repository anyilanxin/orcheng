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

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.script.ScriptContext;

/**
 * 统一的捕获事件订阅上下文（覆盖中间捕获 / 事件网关 / 边界事件 / 事件子流程）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public record EventSubscriptionContext(
    SubscriptionTarget target,
    ActivityContent ownerContext,
    BpmnCatchEventElement catchEvent,
    String activityDefinitionKey,
    boolean interrupting,
    int eventDefinitionIndex,
    ScriptContext scriptContext) {

  public enum SubscriptionTarget {
    ACTIVITY,
    BOUNDARY_EVENT,
    EVENT_SUB_PROCESS
  }

  /** 按子定义视图构造统一上下文（单定义时 {@code eventDefinitionIndex = 0}）。 */
  public static EventSubscriptionContext fromDefinition(
      final SubscriptionTarget target,
      final ActivityContent ownerContext,
      final BpmnCatchEventElement catchEvent,
      final String activityDefinitionKey,
      final int eventDefinitionIndex,
      final ScriptContext scriptContext) {
    return new EventSubscriptionContext(
        target,
        ownerContext,
        catchEvent,
        activityDefinitionKey,
        catchEvent.isInterrupting(),
        eventDefinitionIndex,
        scriptContext);
  }

  /** 订阅准备结果：{@code immediateMatch=true} 表示条件到达即刻命中；{@code emitter} 在预检全通过后统一发射。 */
  public record PreparedSubscription(boolean immediateMatch, Runnable emitter) {
    public static PreparedSubscription deferred(final Runnable emitter) {
      return new PreparedSubscription(false, emitter);
    }

    public static PreparedSubscription immediate(final Runnable emitter) {
      return new PreparedSubscription(true, emitter);
    }

    public static PreparedSubscription immediateOnly() {
      return new PreparedSubscription(true, () -> {});
    }
  }

  /** 单条事件定义的值快照（统一单定义与 {@code Multiple} 子定义）。 */
  public static EventSubscriptionSpec specOf(
      final BpmnCatchEventElement element, final BpmnCatchEventDefinition def) {
    if (def != null) {
      return new EventSubscriptionSpec(
          def.isTimer(),
          def.isMessage(),
          def.isSignal(),
          def.isConditional(),
          def.isLink(),
          def.getTimerProperties(),
          def.getMessage(),
          def.getSignal(),
          def.getCondition(),
          def.getIndex());
    }
    return new EventSubscriptionSpec(
        element.isTimer(),
        element.isMessage(),
        element.isSignal(),
        element.isConditional(),
        element.isLink(),
        element.getTimerProperties(),
        element.getMessage(),
        element.getSignal(),
        element.getCondition(),
        0);
  }
}
