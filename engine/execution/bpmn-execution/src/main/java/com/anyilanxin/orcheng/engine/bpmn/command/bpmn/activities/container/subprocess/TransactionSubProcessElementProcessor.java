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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation.CompensationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;

/**
 * 事务子流程元素处理器（BPMN 2.0.2 §10.2.5 / §13.3）：显式建模三条退出路径：
 *
 * <ol>
 *   <li><strong>NORMAL_COMPLETE</strong>：{@link #onCompleting} / {@link #onCompleted}
 *       正常提交，保留内部已完成可补偿订阅供外层作用域补偿；
 *   <li><strong>CANCEL_ROLLBACK</strong>：{@code CancelEndEvent} 启动排除在途异步补偿的终止批，完成后回调 {@link
 *       #onCompletingAfter}，由 {@link CompensationBehavior} 同步 LIFO 补偿剩余 {@code CREATED}
 *       订阅并等待全部在途补偿收口后触发 {@code CancelBoundaryEvent}；
 *   <li><strong>HAZARD_TERMINATE</strong>：Error / 外部中断 / 取消流程实例直接走 {@link #onTerminating} / {@link
 *       #onTerminated}，不触发自动补偿。
 * </ol>
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class TransactionSubProcessElementProcessor
    extends AbstractSubProcessElementProcessor {
  private final CompensationBehavior compensationBehavior;

  public TransactionSubProcessElementProcessor(final LogEventWriter writer) {
    super(writer);
    this.compensationBehavior = writer.behavior().compensationBehavior();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.TRANSACTION;
  }

  @Override
  protected String containerLabel() {
    return "事务子流程";
  }

  /**
   * CANCEL_ROLLBACK 路径第二阶段（{@code CANCELING_CHILDREN → COMPENSATING → CANCEL_BOUNDARY}）：
   * 事务内所有普通活跃子活动已由 Cancel 终止批清理完毕，开始同步 LIFO 补偿剩余 {@code CREATED} 订阅。
   */
  @Override
  public void onCompletingAfter(
      final BpmnContainer element, final ActivityContent activityContext) {
    final ActivityInstanceRecord txRecord = activityContext.getValue();
    // 持久化标记事务已进入 CANCEL_ROLLBACK 态，供先期在途异步补偿完成后识别继续走回滚分支而非正常提交
    txRecord.setLifeCycle(ActivityInstanceLifeCycle.COMPLETING_AFTER);
    writer.addEvent(
        txRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.UPDATING,
        activityContext.getRequestId(),
        txRecord);
    catchEventBehavior.unsubscribeEventSubProcesses(
        activityContext.getActivityInstanceId(), activityContext.getRequestId());
    compensationBehavior.startTransactionCancelCompensation(activityContext);
  }
}
