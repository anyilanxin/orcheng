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
 * 补偿订阅终态有界分批清理执行器：每次最多取消 50 条未消费订阅并自排续批，防止万级多实例记录一次性删表 OOM。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class BatchCompensationCleanupProcessor extends AbstractBatchProcessor {
  private final CompensationBehavior compensationBehavior;

  public BatchCompensationCleanupProcessor(final LogEventWriter writer) {
    super(writer);
    this.compensationBehavior = writer.behavior().compensationBehavior();
  }

  @Override
  public ProcessInstanceBatchState valueLifeCycle() {
    return ProcessInstanceBatchState.CLEANUP_COMPENSATION;
  }

  @Override
  public void processRecord(final BusinessLogRecord<ProcessInstanceBatchRecord> record) {
    final ProcessInstanceBatchRecord value = record.getValue();
    final boolean hasMore =
        compensationBehavior.cleanupNextBatch(value.getBatchBusinessId(), record.getRequestId());
    if (hasMore) {
      writer.addCommand(
          value.getBatchId(),
          ProcessInstanceBatchState.CLEANUP_COMPENSATION,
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
