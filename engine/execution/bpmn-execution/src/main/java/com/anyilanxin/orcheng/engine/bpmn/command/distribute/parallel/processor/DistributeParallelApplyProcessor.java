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
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.AbstractDistributeParallelProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 目标分区有序分发应用处理器（严格连续性校验 + 同事务原子落业务事件与 {@code WATERMARK_ADVANCED} + 统一回发 ACK）：
 *
 * <ul>
 *   <li>{@code distSeq <= localWm}：重复/过期送达，幂等直接回 ACK；
 *   <li>{@code distSeq > localWm + 1}：检测到空洞，不应用不回 ACK，立即发 {@code PARTITION_SYNC_CHECK} 主动补洞；
 *   <li>{@code distSeq == localWm + 1}：同一事务内调目标业务 {@link LogEventDistributeProcessor}、写 {@code
 *       WATERMARK_ADVANCED} 并注册 post-commit ACK sideEffect。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelApplyProcessor extends AbstractDistributeParallelProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(DistributeParallelApplyProcessor.class);

  private final LogEventWriter writer;
  private final ImmutableDistributeParallelRepository distribute;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DistributeParallelApplyProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.distribute = writer.getRepository().distributeParallelRepository();
    this.distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void processRecord(final BusinessLogRecord<DistributeParallelRecord> record) {
    final DistributeParallelRecord value = record.getValue();
    final long distSeq = value.getDistSeq();
    if (distSeq <= 0L) {
      throw new IllegalStateException(
          "DISTRIBUTE_APPLY missing valid distSeq for distributeId=" + value.getDistributeId());
    }
    final long localWm = distribute.getLastAppliedDistSeq();

    // 分支 1：重复/过期送达，幂等直接回 ACK
    if (distSeq <= localWm) {
      LOG.debug(
          "Duplicate DISTRIBUTE_APPLY ignored on partition={}, distSeq={}, localWm={}",
          writer.getPartitionId(),
          distSeq,
          localWm);
      distributeParallelBehavior.distributeParallelAckWithSeq(value);
      return;
    }

    // 分支 2：检测到空洞，拒绝应用并主动触发 1 分区补洞
    if (distSeq > localWm + 1L) {
      LOG.warn(
          "Gap detected on partition={}, received distSeq={}, localWm={}; requesting sync check",
          writer.getPartitionId(),
          distSeq,
          localWm);
      distributeParallelBehavior.sendSyncCheck(writer.getPartitionId(), localWm);
      return;
    }

    // 分支 3：严格连续命中 (distSeq == localWm + 1)
    final ValueLifeCycle innerLifeCycle = value.getDistributeRecordLifeCycle();
    final LogEventProcessor<?> processor = writer.getProcessors().getProcessor(innerLifeCycle);
    if (!(processor instanceof LogEventDistributeProcessor distributeProcessor)) {
      throw new IllegalStateException(
          "No LogEventDistributeProcessor registered for lifeCycle=" + innerLifeCycle);
    }

    final RecordMetadata innerMetadata = new RecordMetadata();
    innerMetadata
        .recordType(RecordType.COMMAND)
        .valueType(innerLifeCycle.getValueType())
        .valueLifeCycle(innerLifeCycle)
        .operationReference(value.getDistributeId())
        .requestId(record.getRequestId());
    final long innerKey = value.getDistributeRecordId();
    final UnifiedRecordValue innerValue = value.getDistributeRecord();
    final BusinessLogRecord<UnifiedRecordValue> innerRecord =
        new ApplyEnvelopeLogRecord(
            writer.getPartitionId(),
            innerKey,
            value.getDistributeId(),
            record.getPosition(),
            record.getSourceRecordPosition(),
            record.getTimestamp(),
            record.getRequestId(),
            innerMetadata,
            innerValue);

    distributeParallelBehavior.runWithoutAutoAck(
        () -> distributeProcessor.processRecordDistribute(innerRecord));
    writer.addEvent(
        value.getDistributeId(),
        DistributeParallelLifeCycle.WATERMARK_ADVANCED,
        record.getRequestId(),
        value);
    distributeParallelBehavior.distributeParallelAckWithSeq(value);
  }

  /** 只读 {@link BusinessLogRecord} 视图，用于在 {@code DISTRIBUTE_APPLY} 同事务内驱动内层业务处理器。 */
  private record ApplyEnvelopeLogRecord(
      int partitionId,
      long key,
      long operationReferenceKey,
      long position,
      long sourceRecordPosition,
      long timestamp,
      long requestId,
      RecordMetadata metadata,
      UnifiedRecordValue value)
      implements BusinessLogRecord<UnifiedRecordValue> {
    @Override
    public long getKey() {
      return key;
    }

    @Override
    public long getOperationReferenceKey() {
      return operationReferenceKey;
    }

    @Override
    public long getBatchOperationReferenceKey() {
      return metadata.getBatchOperationReference();
    }

    @Override
    public UnifiedRecordValue getValue() {
      return value;
    }

    @Override
    public RecordMetadata getMetadata() {
      return metadata;
    }

    @Override
    public long getRequestId() {
      return requestId;
    }

    @Override
    public int getLength() {
      return metadata.getLength() + (value == null ? 0 : value.getLength());
    }

    @Override
    public long getPosition() {
      return position;
    }

    @Override
    public long getSourceRecordPosition() {
      return sourceRecordPosition;
    }

    @Override
    public long getTimestamp() {
      return timestamp;
    }

    @Override
    public ValueLifeCycle getValueState() {
      return metadata.getLifeCycle();
    }

    @Override
    public RecordType getRecordType() {
      return metadata.getRecordType();
    }

    @Override
    public com.anyilanxin.orcheng.protocol.business.ValueType getValueType() {
      return metadata.getValueType();
    }

    @Override
    public String getRejectionType() {
      return metadata.getRejectionType().name();
    }

    @Override
    public String getRejectionReason() {
      return metadata.getRejectionReason();
    }

    @Override
    public int getShardId() {
      return partitionId;
    }

    @Override
    public String getAuthorizationMetadata() {
      return "";
    }

    @Override
    public String getBrokerVersion() {
      return "";
    }

    @Override
    public int getRecordVersion() {
      return metadata.getRecordVersion();
    }
  }

  @Override
  public DistributeParallelLifeCycle valueLifeCycle() {
    return DistributeParallelLifeCycle.DISTRIBUTE_APPLY;
  }
}
