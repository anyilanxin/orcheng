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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.gateway;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEventBasedGateway;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.*;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 事件网关元素处理器（BPMN 2.0.2 §10.6.6 / §13.5.1）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class EventBasedGatewayElementProcessor
    implements BpmnActivityElementProcessor<BpmnEventBasedGateway> {
  private final LogEventWriter writer;
  private final Behavior behavior;
  private final BatchBehavior batchBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final IncidentBehavior incidentBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final VariableBehavior variableBehavior;
  private final InputOutputBehavior inputOutputBehavior;

  public EventBasedGatewayElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    behavior = writer.behavior();
    catchEventBehavior = behavior.catchEvent();
    incidentBehavior = behavior.incidentBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    variableBehavior = behavior.variableBehavior();
    batchBehavior = behavior.batchBehavior();
    inputOutputBehavior = behavior.inputOutputBehavior();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.EVENT_BASED_GATEWAY;
  }

  @Override
  public Class<BpmnEventBasedGateway> getType() {
    return BpmnEventBasedGateway.class;
  }

  @Override
  public void onActivating(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    for (final BpmnCatchEventElement candidate : element.getEvents()) {
      final Either<String, Boolean> subscribed =
          catchEventBehavior.subscribeCatchEvent(candidate, activityContext, candidate.getId());
      if (subscribed.isLeft()) {
        // 任一分支订阅表达式失败时回滚已建立的兄弟分支订阅并挂 incident
        catchEventBehavior.unsubscribeEvent(activityContext);
        incidentBehavior.createActivityIncident(
            activityContext, ActivityInstanceLifeCycle.ACTIVATED, subscribed.getLeft());
        return;
      }
      if (Boolean.FALSE.equals(subscribed.get())) {
        // 条件分支激活期即满足 true：按声明顺序首个满足者确定性胜出，清理已建兄弟订阅并直接推进
        activityInstanceBehavior.onActivated(element, activityContext);
        catchEventBehavior.completeEventBasedGatewayBranch(
            activityContext.getValue(), candidate.getId(), null, activityContext.getRequestId());
        return;
      }
    }
    activityInstanceBehavior.onActivated(element, activityContext);
  }

  @Override
  public void onCompleting(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
    if (activityOutput.isLeft()) {
      return;
    }
    // 胜出分支捕获事件已由触发器独立推进，此处仅完成网关本身而不扇出所有出边；
    // 若网关因 end 监听器或 outputMapping 暂停导致胜出分支先跑完，此处补发流程实例 COMPLETING
    activityInstanceBehavior.onCompleted(activityContext);
    activityInstanceBehavior.tryCompleteProcessInstanceIfNoChildren(activityContext);
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    catchEventBehavior.unsubscribeEvent(activityContext);
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(
      final BpmnEventBasedGateway element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }
}
