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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCompensation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation.CompensationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * 补偿抛出策略（中间抛出事件与结束事件共享）：支持同步等待（{@code waitForCompletion=true}）与异步批触发（{@code
 * waitForCompletion=false}）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class CompensationThrowEventHandler implements ThrowEventHandler {
  private final CompensationBehavior compensationBehavior;
  private final VariableBehavior variableBehavior;

  public CompensationThrowEventHandler(
      final CompensationBehavior compensationBehavior, final VariableBehavior variableBehavior) {
    this.compensationBehavior = compensationBehavior;
    this.variableBehavior = variableBehavior;
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.COMPENSATION;
  }

  @Override
  public Either<String, Boolean> handleIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    return dispatch(element.getId(), element.getCompensation(), activityContext);
  }

  @Override
  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    return dispatch(element.getId(), element.getCompensation(), activityContext);
  }

  private Either<String, Boolean> dispatch(
      final String elementId,
      final BpmnCompensation compensation,
      final ActivityContent activityContext) {
    if (compensation == null) {
      return Either.left(
          "Compensation throw event '" + elementId + "' has no compensation definition");
    }
    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    final DirectBuffer payload =
        localVariables != null && !localVariables.isEmpty()
            ? wrapArray(convertToMsgPack(localVariables))
            : null;
    final boolean waiting =
        compensationBehavior.triggerCompensation(activityContext, compensation, payload);
    // 同步等待补偿完成时返回 false（抛出节点保持 ACTIVE），否则立即进入 COMPLETING
    return Either.right(!waiting);
  }
}
