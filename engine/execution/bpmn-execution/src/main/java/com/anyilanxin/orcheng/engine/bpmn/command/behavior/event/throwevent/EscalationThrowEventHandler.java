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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEscalation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.EscalationPropagationPolicy;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.PropagationOutcome;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ScopeEventPropagationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * 升级抛出策略（中间抛出事件与结束事件共享）：委托 {@link ScopeEventPropagationBehavior} 沿作用域链冒泡。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class EscalationThrowEventHandler implements ThrowEventHandler {
  private final ScopeEventPropagationBehavior propagationBehavior;
  private final VariableBehavior variableBehavior;

  public EscalationThrowEventHandler(
      final ScopeEventPropagationBehavior propagationBehavior,
      final VariableBehavior variableBehavior) {
    this.propagationBehavior = propagationBehavior;
    this.variableBehavior = variableBehavior;
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.ESCALATION;
  }

  @Override
  public Either<String, Boolean> handleIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    return dispatch(element.getId(), element.getEscalation(), activityContext);
  }

  @Override
  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    return dispatch(element.getId(), element.getEscalation(), activityContext);
  }

  private Either<String, Boolean> dispatch(
      final String elementId,
      final BpmnEscalation escalation,
      final ActivityContent activityContext) {
    if (escalation == null) {
      return Either.left("Escalation throw event '" + elementId + "' has no escalation definition");
    }
    final String escalationCode;
    if (escalation.getEscalationCode() != null && !escalation.getEscalationCode().isEmpty()) {
      escalationCode = escalation.getEscalationCode();
    } else if (escalation.getEscalationCodeExpression() != null) {
      final Either<String, String> evaluated =
          escalation
              .getEscalationCodeExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (evaluated.isLeft()) {
        return Either.left("Escalation code expression failed: " + evaluated.getLeft());
      }
      escalationCode = evaluated.get();
    } else {
      return Either.left(
          "Escalation throw event '" + elementId + "' escalationCode must not be empty");
    }
    if (escalationCode == null || escalationCode.isBlank()) {
      return Either.left(
          "Escalation throw event '" + elementId + "' escalationCode must not be blank");
    }
    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    final DirectBuffer payload =
        localVariables != null && !localVariables.isEmpty()
            ? wrapArray(convertToMsgPack(localVariables))
            : null;
    final PropagationOutcome outcome =
        propagationBehavior.propagate(
            EscalationPropagationPolicy.INSTANCE,
            activityContext,
            escalationCode,
            escalation.getName(),
            payload,
            false);
    // 仅中断捕获时停止抛出节点推进；非中断捕获或未捕获（静默忽略）均继续正常完成
    return Either.right(outcome != PropagationOutcome.CAUGHT_INTERRUPTING);
  }
}
