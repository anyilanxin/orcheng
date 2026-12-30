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

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CancelEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CompensateEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EndEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ErrorEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EscalationEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Message;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Signal;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.TerminateEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengPublishMessage;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;
import java.util.Collection;

/**
 * 结束事件转换器：推导事件语义（普通/消息[任务型或发布型]/信号/补偿/终止）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class EndEventTransformer implements ElementTransformer<EndEvent> {

  /** 返回本转换器处理的模型元素类型。 */
  @Override
  public Class<EndEvent> getType() {
    return EndEvent.class;
  }

  /**
   * 装配结束事件：默认普通语义，存在事件定义时按定义覆写。
   *
   * @param element 结束事件模型元素
   * @param context 转换上下文
   */
  @Override
  public void transform(final EndEvent element, final BpmnTransformContext context) {
    final BpmnEndEvent endEvent =
        context.getCurrentProcess().getElementById(element.getId(), BpmnEndEvent.class);

    endEvent.setEventType(BpmnEventType.NONE);
    final Collection<EventDefinition> eventDefinitions = element.getEventDefinitions();
    if (eventDefinitions == null || eventDefinitions.isEmpty()) {
      return;
    }
    for (final EventDefinition eventDefinition : eventDefinitions) {
      if (eventDefinition instanceof TerminateEventDefinition) {
        endEvent.setTerminateEndEvent(true);
      } else if (eventDefinition instanceof final MessageEventDefinition messageDefinition) {
        applyMessageEndDefinition(element, context, endEvent, messageDefinition);
      } else if (eventDefinition instanceof final SignalEventDefinition signalDefinition) {
        final Signal signal = signalDefinition.getSignal();
        if (signal != null) {
          endEvent.setSignal(context.getSignal(signal.getId()));
          endEvent.setEventType(BpmnEventType.SIGNAL);
        }
      } else if (eventDefinition instanceof final ErrorEventDefinition errorDefinition) {
        if (errorDefinition.getError() != null) {
          endEvent.setError(context.getError(errorDefinition.getError().getId()));
          endEvent.setEventType(BpmnEventType.ERROR);
        }
      } else if (eventDefinition instanceof final EscalationEventDefinition escalationDefinition) {
        if (escalationDefinition.getEscalation() != null) {
          endEvent.setEscalation(
              context.getEscalation(escalationDefinition.getEscalation().getId()));
          endEvent.setEventType(BpmnEventType.ESCALATION);
        }
      } else if (eventDefinition instanceof final CompensateEventDefinition compensateDefinition) {
        endEvent.setCompensation(
            IntermediateThrowEventTransformer.createThrowCompensation(
                compensateDefinition, context));
        endEvent.setEventType(BpmnEventType.COMPENSATION);
      } else if (eventDefinition instanceof CancelEventDefinition) {
        endEvent.setEventType(BpmnEventType.CANCEL);
      }
    }
  }

  private void applyMessageEndDefinition(
      final EndEvent element,
      final BpmnTransformContext context,
      final BpmnEndEvent endEvent,
      final MessageEventDefinition messageDefinition) {
    endEvent.setEventType(BpmnEventType.MESSAGE);
    final OrchengTaskDefinition taskDefinition =
        element.getSingleExtensionElement(OrchengTaskDefinition.class);
    if (taskDefinition != null) {
      BpmnJobProperties jobProperties = endEvent.getJobProperties();
      if (jobProperties == null) {
        jobProperties = new BpmnJobProperties();
        endEvent.setJobProperties(jobProperties);
      }
      JobWorkerTaskTransformer.applyTaskDefinition(jobProperties, taskDefinition, context);
      return;
    }
    final OrchengPublishMessage publishMessage =
        messageDefinition.getSingleExtensionElement(OrchengPublishMessage.class);
    final Message message = messageDefinition.getMessage();
    if (publishMessage != null && message != null) {
      final BpmnMessage bpmnMessage = context.getMessage(message.getId());
      endEvent.setMessagePublishProperties(
          IntermediateThrowEventTransformer.applyPublishMessage(
              bpmnMessage, publishMessage, context));
    }
  }
}
