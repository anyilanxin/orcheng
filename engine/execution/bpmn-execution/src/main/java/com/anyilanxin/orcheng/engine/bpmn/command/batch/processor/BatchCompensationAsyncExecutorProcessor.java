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
package com.anyilanxin.orcheng.engine.bpmn.command.batch.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.AbstractBatchProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation.CompensationBehavior;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;

/**
 * 异步补偿批执行器（{@code waitForCompletion=false}）：每轮从 RocksDB LIFO 逆序游标仅认领并激活 1 条匹配 {@code CREATED}
 * 订阅，若仍有剩余则更新游标自排续批，杜绝大批量多实例异步补偿引发 OOM 或 Raft 帧超限。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class BatchCompensationAsyncExecutorProcessor extends AbstractBatchProcessor {
  private final CompensationBehavior compensationBehavior;

  public BatchCompensationAsyncExecutorProcessor(final LogEventWriter writer) {
    super(writer);
    this.compensationBehavior = writer.behavior().compensationBehavior();
  }

  @Override
  public ProcessInstanceBatchState valueLifeCycle() {
    return ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC;
  }

  @Override
  public void processRecord(final BusinessLogRecord<ProcessInstanceBatchRecord> record) {
    final ProcessInstanceBatchRecord value = record.getValue();
    final long cursorSeq =
        value.getCurrentExecutionId() < 0 ? Long.MAX_VALUE : value.getCurrentExecutionId();
    final long triggeredSeq =
        compensationBehavior.triggerNextAsyncStep(
            value.getBatchBusinessId(),
            value.getTargetActivityDefinitionKey(),
            cursorSeq,
            value.getVariablesBuffer(),
            record.getRequestId());
    if (triggeredSeq >= 0) {
      value.setCurrentExecutionId(triggeredSeq);
      writer.addCommand(
          value.getBatchId(),
          ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC,
          record.getRequestId(),
          value);
    } else {
      writer.addEvent(
          value.getBatchId(),
          ProcessInstanceBatchState.BATCH_COMPLETED,
          record.getRequestId(),
          value);
    }
  }
}
