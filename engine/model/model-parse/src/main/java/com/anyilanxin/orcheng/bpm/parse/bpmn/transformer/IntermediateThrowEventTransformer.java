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
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Activity;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CompensateEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EscalationEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.IntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.LinkEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengPublishMessage;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCompensation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnThrowEventDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;
import java.util.Collection;

/**
 * 中间抛出事件转换器：按声明顺序遍历全部事件定义（向后兼容单定义便捷字段，多定义节点标记 {@link BpmnEventType#MULTIPLE}）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class IntermediateThrowEventTransformer
    implements ElementTransformer<IntermediateThrowEvent> {

  @Override
  public Class<IntermediateThrowEvent> getType() {
    return IntermediateThrowEvent.class;
  }

  @Override
  public void transform(final IntermediateThrowEvent element, final BpmnTransformContext context) {
    final BpmnIntermediateThrowEvent throwEvent =
        context
            .getCurrentProcess()
            .getElementById(element.getId(), BpmnIntermediateThrowEvent.class);

    throwEvent.setEventType(BpmnEventType.NONE);
    final Collection<EventDefinition> eventDefinitions = element.getEventDefinitions();
    if (eventDefinitions == null || eventDefinitions.isEmpty()) {
      return;
    }
    final boolean isMultiple = eventDefinitions.size() > 1;
    int index = 0;
    for (final EventDefinition eventDefinition : eventDefinitions) {
      final BpmnThrowEventDefinition def =
          new BpmnThrowEventDefinition(index, eventDefinition.getId());
      final boolean isPrimary = index == 0;
      if (eventDefinition instanceof final MessageEventDefinition messageDefinition) {
        applyMessageThrowDefinition(
            element, context, throwEvent, def, messageDefinition, isPrimary, isMultiple);
      } else if (eventDefinition instanceof final LinkEventDefinition linkDefinition) {
        final var link =
            context.getLink(
                linkDefinition.getScope().getAttributeValue("id"), linkDefinition.getName());
        def.setLink(link);
        def.setEventType(BpmnEventType.LINK);
        if (isPrimary) {
          throwEvent.setLink(link);
          throwEvent.setEventType(BpmnEventType.LINK);
        }
      } else if (eventDefinition instanceof final EscalationEventDefinition escalationDefinition) {
        final var escalation = context.getEscalation(escalationDefinition.getEscalation().getId());
        def.setEscalation(escalation);
        def.setEventType(BpmnEventType.ESCALATION);
        if (isPrimary) {
          throwEvent.setEscalation(escalation);
          throwEvent.setEventType(BpmnEventType.ESCALATION);
        }
      } else if (eventDefinition instanceof final SignalEventDefinition signalDefinition) {
        final var signal = context.getSignal(signalDefinition.getSignal().getId());
        def.setSignal(signal);
        def.setEventType(BpmnEventType.SIGNAL);
        if (isPrimary) {
          throwEvent.setSignal(signal);
          throwEvent.setEventType(BpmnEventType.SIGNAL);
        }
      } else if (eventDefinition instanceof final CompensateEventDefinition compensateDefinition) {
        applyCompensationDefinition(context, throwEvent, def, compensateDefinition, isPrimary);
      }
      throwEvent.addThrowDefinition(def);
      index++;
    }
    if (isMultiple) {
      throwEvent.setEventType(BpmnEventType.MULTIPLE);
    }
  }

  private void applyMessageThrowDefinition(
      final IntermediateThrowEvent element,
      final BpmnTransformContext context,
      final BpmnIntermediateThrowEvent executableElement,
      final BpmnThrowEventDefinition def,
      final MessageEventDefinition messageEventDefinition,
      final boolean isPrimary,
      final boolean isMultiple) {
    def.setEventType(BpmnEventType.MESSAGE);
    if (isPrimary) {
      executableElement.setEventType(BpmnEventType.MESSAGE);
    }
    if (!isMultiple) {
      final OrchengTaskDefinition taskDefinition =
          element.getSingleExtensionElement(OrchengTaskDefinition.class);
      if (taskDefinition != null) {
        BpmnJobProperties jobProperties = executableElement.getJobProperties();
        if (jobProperties == null) {
          jobProperties = new BpmnJobProperties();
          executableElement.setJobProperties(jobProperties);
        }
        JobWorkerTaskTransformer.applyTaskDefinition(jobProperties, taskDefinition, context);
        return;
      }
    }
    final BpmnMessage message = context.getMessage(messageEventDefinition.getMessage().getId());
    final OrchengPublishMessage publishMessage =
        messageEventDefinition.getSingleExtensionElement(OrchengPublishMessage.class);
    final var publishProps = applyPublishMessage(message, publishMessage, context);
    def.setMessagePublishProperties(publishProps);
    if (isPrimary) {
      executableElement.setMessagePublishProperties(publishProps);
    }
  }

  static BpmnIntermediateThrowEvent.MessagePublishProperties applyPublishMessage(
      final BpmnMessage message,
      final OrchengPublishMessage publishMessage,
      final BpmnTransformContext context) {
    final BpmnIntermediateThrowEvent.MessagePublishProperties publishProperties =
        new BpmnIntermediateThrowEvent.MessagePublishProperties();
    publishProperties.setMessageNameExpression(message.getMessageNameExpression());
    publishProperties.setMessageName(message.getMessageName());
    publishProperties.setCorrelationKeyExpression(
        context.parseExpression(publishMessage.getCorrelationKey()));
    return publishProperties;
  }

  private void applyCompensationDefinition(
      final BpmnTransformContext context,
      final BpmnIntermediateThrowEvent executableElement,
      final BpmnThrowEventDefinition def,
      final CompensateEventDefinition eventDefinition,
      final boolean isPrimary) {
    final BpmnCompensation compensation = createThrowCompensation(eventDefinition, context);
    def.setCompensation(compensation);
    def.setEventType(BpmnEventType.COMPENSATION);
    if (isPrimary) {
      executableElement.setCompensation(compensation);
      executableElement.setEventType(BpmnEventType.COMPENSATION);
    }
  }

  static BpmnCompensation createThrowCompensation(
      final CompensateEventDefinition eventDefinition, final BpmnTransformContext context) {
    final BpmnCompensation compensation = new BpmnCompensation(eventDefinition.getId());
    // BPMN 2.0.2 §10.4.5：waitForCompletion 缺省语义为 true（xml-model 无 XSD default 会返回 false）
    final String rawWait = eventDefinition.getAttributeValue("waitForCompletion");
    compensation.setWaitForCompletion(rawWait == null || Boolean.parseBoolean(rawWait));
    final Activity activityRef = eventDefinition.getActivity();
    if (activityRef != null) {
      compensation.setReferencedCompensationActivity(
          context.getCurrentProcess().getElementById(activityRef.getId(), BpmnActivity.class));
    }
    return compensation;
  }
}
