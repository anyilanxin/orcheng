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

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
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
  private final LogEventWriter writer;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final BatchBehavior batchBehavior;

  public CancelThrowEventHandler(
      final LogEventWriter writer,
      final ImmutableActivityInstanceRepository activityInstance,
      final BatchBehavior batchBehavior) {
    this.writer = writer;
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
    // 防并发 CancelEndEvent 双补偿：仅首个 ACTIVE 且未进入 COMPLETING_AFTER 的取消触发创建批并立即写事件占位
    if (transactionRecord.getState() != ActivityInstanceState.ACTIVE
        || transactionRecord.getLifeCycle() == ActivityInstanceLifeCycle.COMPLETING_AFTER) {
      return Either.right(false);
    }
    transactionRecord.setLifeCycle(ActivityInstanceLifeCycle.COMPLETING_AFTER);
    writer.addEvent(
        transactionRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.COMPLETING_AFTER,
        activityContext.getRequestId(),
        transactionRecord);
    batchBehavior.createTransactionCancelBatch(transactionRecord, activityContext.getRequestId());
    return Either.right(false);
  }
}
