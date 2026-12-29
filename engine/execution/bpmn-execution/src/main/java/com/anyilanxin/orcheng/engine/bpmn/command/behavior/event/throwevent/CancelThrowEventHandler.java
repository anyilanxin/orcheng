/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 取消结束事件策略（事务子流程专用）：启动事务 Cancel 终止批（排除在途异步补偿处理器）， 全部普通子活动终止后回调事务 {@code COMPLETING_AFTER} 启动同步 LIFO
 * 补偿。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class CancelThrowEventHandler implements ThrowEventHandler {
  private final ImmutableActivityInstanceRepository activityInstance;
  private final BatchBehavior batchBehavior;

  public CancelThrowEventHandler(
      final ImmutableActivityInstanceRepository activityInstance,
      final BatchBehavior batchBehavior) {
    this.activityInstance = activityInstance;
    this.batchBehavior = batchBehavior;
  }

  @Override
  public BpmnEventType eventType() {
    return BpmnEventType.CANCEL;
  }

  @Override
  public Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    final long processInstanceId = activityContext.getProcessInstanceId();
    long scopeId = activityContext.getParentActivityInstanceId();
    ActivityInstanceRecord transactionRecord = null;
    while (scopeId != processInstanceId) {
      final ActivityInstanceRecord candidate = activityInstance.getRecord(scopeId);
      if (candidate == null) {
        break;
      }
      if (candidate.getActivityDefinitionType() == BpmnElementType.TRANSACTION) {
        transactionRecord = candidate;
        break;
      }
      scopeId = candidate.getParentActivityInstanceId();
    }
    if (transactionRecord == null) {
      return Either.left(
          "Cancel end event '"
              + element.getId()
              + "' must execute inside a transaction subprocess");
    }
    batchBehavior.createTransactionCancelBatch(transactionRecord, activityContext.getRequestId());
    return Either.right(false);
  }
}
