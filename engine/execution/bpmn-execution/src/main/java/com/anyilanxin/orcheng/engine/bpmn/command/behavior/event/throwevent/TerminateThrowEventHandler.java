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

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 终止结束事件策略（BPMN 2.0.2 §10.4.5）：正常终结当前作用域其余全部活跃分支（不触发补偿）， 顶层流程完成后推进 {@code
 * COMPLETED}，子流程/多实例体完成后推进父容器 {@code COMPLETING}。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class TerminateThrowEventHandler {
  private final BatchBehavior batchBehavior;

  public TerminateThrowEventHandler(final BatchBehavior batchBehavior) {
    this.batchBehavior = batchBehavior;
  }

  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    final boolean parentIsProcessInstance =
        activityContext.getParentActivityInstanceId() == activityContext.getProcessInstanceId();
    batchBehavior.createTerminateScopeBatch(activityContext, parentIsProcessInstance);
    return Either.right(true);
  }
}
