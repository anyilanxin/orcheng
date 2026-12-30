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
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Association;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CancelEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CatchEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CompensateEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Condition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ConditionalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ErrorEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EscalationEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.LinkEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.TimerEventDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCompensation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnError;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEscalation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnLink;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.TransformHelper;
import java.util.Collection;

/**
 * 捕获事件转换器：按声明顺序遍历全部事件定义装配载荷（向后兼容单定义便捷字段，多定义节点标记 {@link BpmnEventType#MULTIPLE}）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class CatchEventTransformer implements ElementTransformer<CatchEvent> {

  @Override
  public Class<CatchEvent> getType() {
    return CatchEvent.class;
  }

  @Override
  public void transform(final CatchEvent element, final BpmnTransformContext context) {
    final BpmnProcess process = context.getCurrentProcess();
    final BpmnCatchEventElement executableElement =
        process.getElementById(element.getId(), BpmnCatchEventElement.class);
    executableElement.setParallelMultiple(element.isParallelMultiple());

    final Collection<EventDefinition> eventDefinitions = element.getEventDefinitions();
    if (eventDefinitions == null || eventDefinitions.isEmpty()) {
      return;
    }

    int index = 0;
    for (final EventDefinition eventDefinition : eventDefinitions) {
      final BpmnCatchEventDefinition def =
          new BpmnCatchEventDefinition(index, eventDefinition.getId());
      final boolean isPrimary = index == 0;
      if (eventDefinition instanceof final MessageEventDefinition messageDefinition) {
        applyMessageDefinition(context, executableElement, def, messageDefinition, isPrimary);
      } else if (eventDefinition instanceof final TimerEventDefinition timerDefinition) {
        applyTimerDefinition(context, executableElement, def, timerDefinition, isPrimary);
      } else if (eventDefinition instanceof final ErrorEventDefinition errorDefinition) {
        applyErrorDefinition(context, executableElement, def, errorDefinition, isPrimary);
      } else if (eventDefinition instanceof final LinkEventDefinition linkDefinition) {
        applyLinkDefinition(context, executableElement, def, linkDefinition, isPrimary);
      } else if (eventDefinition instanceof final EscalationEventDefinition escalationDefinition) {
        applyEscalationDefinition(context, executableElement, def, escalationDefinition, isPrimary);
      } else if (eventDefinition instanceof final SignalEventDefinition signalDefinition) {
        applySignalDefinition(context, executableElement, def, signalDefinition, isPrimary);
      } else if (eventDefinition instanceof final CompensateEventDefinition compensateDefinition) {
        applyCompensationDefinition(
            context, element, executableElement, def, compensateDefinition, isPrimary);
      } else if (eventDefinition
          instanceof final ConditionalEventDefinition conditionalDefinition) {
        applyConditionalDefinition(
            context, executableElement, def, conditionalDefinition, isPrimary);
      } else if (eventDefinition instanceof CancelEventDefinition) {
        def.setEventType(BpmnEventType.CANCEL);
        if (isPrimary) {
          executableElement.setEventType(BpmnEventType.CANCEL);
        }
      }
      executableElement.addEventDefinition(def);
      index++;
    }
    if (index > 1) {
      executableElement.setEventType(BpmnEventType.MULTIPLE);
    }
  }

  private void applyMessageDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final MessageEventDefinition messageEventDefinition,
      final boolean isPrimary) {
    final var message = context.getMessage(messageEventDefinition.getMessage().getId());
    def.setMessage(message);
    def.setEventType(BpmnEventType.MESSAGE);
    if (isPrimary) {
      executableElement.setMessage(message);
      executableElement.setEventType(BpmnEventType.MESSAGE);
    }
  }

  private void applyTimerDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final TimerEventDefinition timerEventDefinition,
      final boolean isPrimary) {
    BpmnCatchEventElement.TimerProperties timerProperties = null;
    if (timerEventDefinition.getTimeDuration() != null) {
      final String duration = timerEventDefinition.getTimeDuration().getTextContent();
      timerProperties = TransformHelper.durationTimer(context.parseExpression(duration), duration);
    } else if (timerEventDefinition.getTimeCycle() != null) {
      final String cycle = timerEventDefinition.getTimeCycle().getTextContent();
      timerProperties = TransformHelper.cycleTimer(context.parseExpression(cycle), cycle);
    } else if (timerEventDefinition.getTimeDate() != null) {
      final String timeDate = timerEventDefinition.getTimeDate().getTextContent();
      timerProperties = TransformHelper.dateTimer(context.parseExpression(timeDate), timeDate);
    }
    def.setTimerProperties(timerProperties);
    def.setEventType(BpmnEventType.TIMER);
    if (isPrimary) {
      executableElement.setTimerProperties(timerProperties);
      executableElement.setEventType(BpmnEventType.TIMER);
    }
  }

  private void applyErrorDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final ErrorEventDefinition errorEventDefinition,
      final boolean isPrimary) {
    final var error = errorEventDefinition.getError();
    final BpmnError executableError;
    if (error == null) {
      executableError = new BpmnError("");
      executableError.setErrorCode("");
    } else {
      executableError = context.getError(error.getId());
    }
    def.setError(executableError);
    def.setEventType(BpmnEventType.ERROR);
    if (isPrimary) {
      executableElement.setError(executableError);
      executableElement.setEventType(BpmnEventType.ERROR);
    }
  }

  private void applyEscalationDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final EscalationEventDefinition escalationEventDefinition,
      final boolean isPrimary) {
    final var escalation = escalationEventDefinition.getEscalation();
    final BpmnEscalation executableEscalation;
    if (escalation == null) {
      executableEscalation = new BpmnEscalation("");
      executableEscalation.setEscalationCode("");
    } else {
      executableEscalation = context.getEscalation(escalation.getId());
    }
    def.setEscalation(executableEscalation);
    def.setEventType(BpmnEventType.ESCALATION);
    if (isPrimary) {
      executableElement.setEscalation(executableEscalation);
      executableElement.setEventType(BpmnEventType.ESCALATION);
    }
  }

  private void applySignalDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final SignalEventDefinition signalEventDefinition,
      final boolean isPrimary) {
    final var signal = context.getSignal(signalEventDefinition.getSignal().getId());
    def.setSignal(signal);
    def.setEventType(BpmnEventType.SIGNAL);
    if (isPrimary) {
      executableElement.setSignal(signal);
      executableElement.setEventType(BpmnEventType.SIGNAL);
    }
  }

  private void applyLinkDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final LinkEventDefinition linkEventDefinition,
      final boolean isPrimary) {
    def.setLink(true);
    def.setEventType(BpmnEventType.LINK);
    if (isPrimary) {
      executableElement.setLink(true);
      executableElement.setEventType(BpmnEventType.LINK);
    }
    final BpmnLink link = new BpmnLink(linkEventDefinition.getId());
    link.setName(linkEventDefinition.getName());
    link.setCatchEvent(executableElement);
    context.addLink(linkEventDefinition.getScope().getAttributeValue("id"), link);
  }

  private void applyCompensationDefinition(
      final BpmnTransformContext context,
      final CatchEvent element,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final CompensateEventDefinition eventDefinition,
      final boolean isPrimary) {
    final Collection<Association> associations =
        element.getParentElement().getChildElementsByType(Association.class);
    String compensationHandlerId = null;
    if (associations != null) {
      for (final Association association : associations) {
        if (association.getSource().getId().equals(element.getId())) {
          compensationHandlerId = association.getTarget().getId();
          break;
        }
      }
    }
    BpmnCompensation compensation = null;
    if (compensationHandlerId != null) {
      final BpmnActivity compensationHandler =
          context.getCurrentProcess().getElementById(compensationHandlerId, BpmnActivity.class);
      compensation = new BpmnCompensation(eventDefinition.getId());
      compensation.setCompensationHandler(compensationHandler);
    }
    def.setCompensation(compensation);
    def.setEventType(BpmnEventType.COMPENSATION);
    if (isPrimary) {
      if (compensation != null) {
        executableElement.setCompensation(compensation);
      }
      executableElement.setEventType(BpmnEventType.COMPENSATION);
    }
  }

  private void applyConditionalDefinition(
      final BpmnTransformContext context,
      final BpmnCatchEventElement executableElement,
      final BpmnCatchEventDefinition def,
      final ConditionalEventDefinition eventDefinition,
      final boolean isPrimary) {
    final Condition condition = eventDefinition.getCondition();
    if (condition != null && condition.getTextContent() != null) {
      final var expr = context.parseExpression(condition.getTextContent());
      def.setCondition(expr);
      if (isPrimary) {
        executableElement.setCondition(expr);
      }
    }
    def.setEventType(BpmnEventType.CONDITIONAL);
    if (isPrimary) {
      executableElement.setEventType(BpmnEventType.CONDITIONAL);
    }
  }
}
