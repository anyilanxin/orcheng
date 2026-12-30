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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnError;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;

/**
 * 错误事件冒泡策略（恒中断；未捕获挂 Incident）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class ErrorPropagationPolicy implements PropagationPolicy {
  public static final ErrorPropagationPolicy INSTANCE = new ErrorPropagationPolicy();

  private ErrorPropagationPolicy() {}

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.ERROR;
  }

  @Override
  public String catchCodeOf(final BpmnCatchEventElement catchEvent) {
    final BpmnError error = catchEvent.getError();
    return error == null ? "" : error.getErrorCode();
  }

  @Override
  public PropagationOutcome onUnhandled(
      final IncidentBehavior incidentBehavior,
      final ActivityContent sourceContext,
      final String thrownCode,
      final String errorMessage) {
    final String detail =
        errorMessage != null && !errorMessage.isBlank() ? ": " + errorMessage : "";
    incidentBehavior.createActivityIncident(
        sourceContext,
        ActivityInstanceLifeCycle.ACTIVATED,
        "UNHANDLED_ERROR_EVENT: Unhandled error '" + thrownCode + "'" + detail);
    return PropagationOutcome.UNHANDLED_INCIDENT;
  }
}
