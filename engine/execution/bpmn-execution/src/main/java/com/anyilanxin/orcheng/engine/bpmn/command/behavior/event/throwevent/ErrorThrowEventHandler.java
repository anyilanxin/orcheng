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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnError;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ErrorPropagationPolicy;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ScopeEventPropagationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * 错误结束事件策略：求值错误码后委托 {@link ScopeEventPropagationBehavior} 沿作用域链冒泡。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class ErrorThrowEventHandler implements ThrowEventHandler {
  private final ScopeEventPropagationBehavior propagationBehavior;
  private final VariableBehavior variableBehavior;

  public ErrorThrowEventHandler(
      final ScopeEventPropagationBehavior propagationBehavior,
      final VariableBehavior variableBehavior) {
    this.propagationBehavior = propagationBehavior;
    this.variableBehavior = variableBehavior;
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.ERROR;
  }

  @Override
  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    final BpmnError error = element.getError();
    if (error == null) {
      return Either.left("Error end event '" + element.getId() + "' has no error definition");
    }
    final String errorCode;
    if (error.getErrorCode() != null && !error.getErrorCode().isEmpty()) {
      errorCode = error.getErrorCode();
    } else if (error.getErrorCodeExpression() != null) {
      final Either<String, String> evaluated =
          error
              .getErrorCodeExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (evaluated.isLeft()) {
        return Either.left("Error code expression failed: " + evaluated.getLeft());
      }
      errorCode = evaluated.get();
    } else {
      return Either.left("Error end event '" + element.getId() + "' errorCode must not be empty");
    }
    if (errorCode == null || errorCode.isBlank()) {
      return Either.left("Error end event '" + element.getId() + "' errorCode must not be blank");
    }
    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    final DirectBuffer payload =
        localVariables != null && !localVariables.isEmpty()
            ? wrapArray(convertToMsgPack(localVariables))
            : null;
    // 无论被中断捕获还是未捕获挂 Incident，ErrorEndEvent 均不再推进 COMPLETING
    propagationBehavior.propagate(
        ErrorPropagationPolicy.INSTANCE,
        activityContext,
        errorCode,
        error.getName(),
        payload,
        false);
    return Either.right(false);
  }
}
