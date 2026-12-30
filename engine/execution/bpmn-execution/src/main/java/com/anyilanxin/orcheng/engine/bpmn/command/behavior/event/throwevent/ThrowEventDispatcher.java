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

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 抛出事件分发器（Registry + Strategy）：基于 {@link EnumMap} 按 {@link BpmnEventType} O(1) 分发到具体策略，
 * 消除中间抛出事件与结束事件处理器中的重复条件分支。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class ThrowEventDispatcher {
  private final Map<BpmnEventType, ThrowEventHandler> handlers = new EnumMap<>(BpmnEventType.class);
  private final TerminateThrowEventHandler terminateHandler;

  public ThrowEventDispatcher(final List<ThrowEventHandler> handlerList) {
    this(handlerList, null);
  }

  public ThrowEventDispatcher(
      final List<ThrowEventHandler> handlerList,
      final TerminateThrowEventHandler terminateHandler) {
    this.terminateHandler = terminateHandler;
    for (final ThrowEventHandler handler : handlerList) {
      final ThrowEventHandler prev = handlers.put(handler.eventType(), handler);
      if (prev != null) {
        throw new IllegalStateException(
            "Duplicate ThrowEventHandler registered for eventType: " + handler.eventType());
      }
    }
  }

  /** 分发中间抛出事件；{@code NONE} 直接完成。 */
  public Either<String, Boolean> dispatchIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    final BpmnEventType eventType =
        element.isMultipleThrowEvent() ? BpmnEventType.MULTIPLE : element.getEventType();
    if (eventType == BpmnEventType.NONE || eventType == BpmnEventType.UNSPECIFIED) {
      return Either.right(true);
    }
    final ThrowEventHandler handler = handlers.get(eventType);
    if (handler == null) {
      throw new IllegalStateException(
          "No ThrowEventHandler registered for intermediate throw event type: " + eventType);
    }
    return handler.handleIntermediateThrow(element, activityContext);
  }

  /**
   * 分发结束抛出事件；无抛出语义（NONE/UNSPECIFIED）返回 {@code Right(true)}；终止结束事件独立走 {@link
   * TerminateThrowEventHandler}。
   */
  public Either<String, Boolean> dispatchEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    if (element.isTerminateEndEvent()) {
      if (terminateHandler == null) {
        throw new IllegalStateException(
            "No TerminateThrowEventHandler registered for terminate end event: " + element.getId());
      }
      return terminateHandler.handleEndThrow(element, activityContext);
    }
    final BpmnEventType eventType = element.getEventType();
    if (eventType == BpmnEventType.NONE || eventType == BpmnEventType.UNSPECIFIED) {
      return Either.right(true);
    }
    final ThrowEventHandler handler = handlers.get(eventType);
    if (handler == null) {
      throw new IllegalStateException(
          "No ThrowEventHandler registered for end event type: " + eventType);
    }
    return handler.handleEndThrow(element, activityContext);
  }
}
