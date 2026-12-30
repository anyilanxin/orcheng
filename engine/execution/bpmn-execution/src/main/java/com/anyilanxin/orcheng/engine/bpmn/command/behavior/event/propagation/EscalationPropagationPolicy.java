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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEscalation;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 升级事件冒泡策略（支持中断与非中断；未捕获按 BPMN 2.0.2 §10.4.5 静默忽略并继续）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class EscalationPropagationPolicy implements PropagationPolicy {
  private static final Logger LOG = LoggerFactory.getLogger(EscalationPropagationPolicy.class);
  public static final EscalationPropagationPolicy INSTANCE = new EscalationPropagationPolicy();

  private EscalationPropagationPolicy() {}

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.ESCALATION;
  }

  @Override
  public String catchCodeOf(final BpmnCatchEventElement catchEvent) {
    final BpmnEscalation escalation = catchEvent.getEscalation();
    return escalation == null ? "" : escalation.getEscalationCode();
  }

  @Override
  public PropagationOutcome onUnhandled(
      final IncidentBehavior incidentBehavior,
      final ActivityContent sourceContext,
      final String thrownCode,
      final String errorMessage) {
    LOG.debug(
        "Unhandled escalation '{}' on activity {} (ignored per BPMN 2.0.2 §10.4.5)",
        thrownCode,
        sourceContext.getActivityInstanceId());
    return PropagationOutcome.UNHANDLED_SILENT;
  }
}
