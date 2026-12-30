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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 消息抛出策略（中间抛出事件与结束事件共享）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class MessageThrowEventHandler implements ThrowEventHandler {
  private final CatchEventBehavior catchEventBehavior;
  private final JobBehavior jobBehavior;

  public MessageThrowEventHandler(
      final CatchEventBehavior catchEventBehavior, final JobBehavior jobBehavior) {
    this.catchEventBehavior = catchEventBehavior;
    this.jobBehavior = jobBehavior;
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.MESSAGE;
  }

  @Override
  public Either<String, Boolean> handleIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    return dispatch(
        element.getJobProperties(), element.getMessagePublishProperties(), activityContext);
  }

  @Override
  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    return dispatch(
        element.getJobProperties(), element.getMessagePublishProperties(), activityContext);
  }

  private Either<String, Boolean> dispatch(
      final BpmnJobProperties jobProperties,
      final BpmnIntermediateThrowEvent.MessagePublishProperties publishProperties,
      final ActivityContent activityContext) {
    if (jobProperties != null) {
      return jobBehavior
          .createActivityJob(jobProperties, activityContext)
          .fold(Either::left, _ -> Either.right(false));
    }
    return catchEventBehavior.publishMessage(publishProperties, activityContext);
  }
}
