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
package com.anyilanxin.orcheng.bpm.parse.bpmn.transformer;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventBasedGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEventBasedGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSequenceFlow;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;
import java.util.ArrayList;
import java.util.List;

/**
 * 事件网关转换器：在连线与捕获事件载荷装配完成后（阶段三），收集后继捕获事件并标记 {@code connectedToEventBasedGateway}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class EventBasedGatewayTransformer implements ElementTransformer<EventBasedGateway> {

  @Override
  public Class<EventBasedGateway> getType() {
    return EventBasedGateway.class;
  }

  @Override
  public void transform(final EventBasedGateway element, final BpmnTransformContext context) {
    final BpmnEventBasedGateway gateway =
        context.getCurrentProcess().getElementById(element.getId(), BpmnEventBasedGateway.class);
    final List<BpmnSequenceFlow> outgoing = gateway.getOutgoing();
    if (outgoing == null || outgoing.isEmpty()) {
      return;
    }
    final List<BpmnCatchEventElement> events = new ArrayList<>(outgoing.size());
    for (final BpmnSequenceFlow flow : outgoing) {
      if (flow.getTarget() instanceof final BpmnCatchEventElement catchEvent) {
        catchEvent.setConnectedToEventBasedGateway(true);
        events.add(catchEvent);
      }
    }
    gateway.setEvents(events);
  }
}
