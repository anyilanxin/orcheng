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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnLink;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 链接中间抛出策略（BPMN 2.0.2 §10.4.3）：在同作用域内直接激活配对的链接中间捕获事件，抛出节点本身不走顺序流。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class LinkThrowEventHandler implements ThrowEventHandler {
  private final LogEventWriter writer;
  private final ImmutableProcessInstanceRepository processInstance;

  public LinkThrowEventHandler(final LogEventWriter writer) {
    this.writer = writer;
    this.processInstance = writer.getRepository().processInstanceRepository();
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.LINK;
  }

  @Override
  public Either<String, Boolean> handleIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    final BpmnLink link = element.getLink();
    if (link == null || link.getCatchEvent() == null) {
      return Either.left(
          "Link throw event '" + element.getId() + "' has no paired catch event in the same scope");
    }
    final BpmnCatchEventElement catchEvent = link.getCatchEvent();
    // 在抛出事件完成前排入配对捕获事件 ACTIVATING 命令，避免无出边抛出节点提前触发父容器收口
    final ActivityInstanceRecord catchRecord = activityContext.copyBase();
    catchRecord
        .setActivityInstanceId(writer.nextShardKey(activityContext.getProcessInstanceId()))
        .setParentActivityInstanceId(activityContext.getParentActivityInstanceId())
        .setStartActivityInstanceId(activityContext.getActivityInstanceId())
        .setStartActivityDefinitionKey(activityContext.getActivityDefinitionKey())
        .setActivityDefinitionKey(catchEvent.getId())
        .setActivityDefinitionName(catchEvent.getName())
        .setActivityDefinitionType(catchEvent.getElementType())
        .setSequenceCounter(
            processInstance.getSequenceCounter(activityContext.getProcessInstanceId()))
        .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATING);
    writer.addCommand(
        catchRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        activityContext.getRequestId(),
        catchRecord);
    return Either.right(true);
  }
}
