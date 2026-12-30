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
package com.anyilanxin.orcheng.engine.bpmn;

import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseWriter;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.RecordAppendEntryFactory;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.TypedRecordReader;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.UnwrittenRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.CommandApiValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryAppliers;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.utils.CloseableSilently;
import java.util.*;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 批处理收集器：聚合一批处理结果并在关闭时统一提交。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BatchProcessingCollect implements CloseableSilently {
  private final Deque<BusinessLogRecord<?>> toProcess = new ArrayDeque<>();
  private final List<AppendEntry> toWrite = new ArrayList<>();
  private final CommandApiHandle commandApiHandle;
  private Optional<BrokerResponseWriter<UnifiedRecordValue>> responseWriter = Optional.empty();
  private final BusinessRepositoryAppliers applier;
  private final int partitionId;
  private int processSize = 0;
  private int stateSize = 0;
  private final RecordValueMapper valueMapper = DefaultRecordValueMapper.getInstance();

  private final List<SideEffectProducer> sideEffectProducers = new ArrayList<>();

  public BatchProcessingCollect(
      final CommandApiHandle commandApiHandle,
      final BusinessRepositoryAppliers applier,
      final int partitionId) {
    this.commandApiHandle = commandApiHandle;
    this.applier = applier;
    this.partitionId = partitionId;
  }

  public void reset() {
    toProcess.clear();
    toWrite.clear();
    processSize = 0;
    stateSize = 0;
    responseWriter = Optional.empty();
    sideEffectProducers.clear();
  }

  public BatchProcessingCollect addInitCommand(final BusinessLogRecord<?> logRecord) {
    reset();
    processSize++;
    toProcess.addLast(logRecord);
    return this;
  }

  public BatchProcessingCollect addCommand(
      final long key, final UnifiedRecordValue recordValue, final RecordMetadata metadata) {
    final UnwrittenRecord logRecord = new UnwrittenRecord(key, partitionId, recordValue, metadata);
    toProcess.addLast(logRecord);
    processSize++;
    return this;
  }

  public BatchProcessingCollect addCommandWrite(
      final UnifiedRecordValue recordValue, final RecordMetadata metadata) {
    final AppendEntry logAppendEntry = RecordAppendEntryFactory.of(metadata, recordValue);
    toWrite.add(logAppendEntry);
    processSize++;
    return this;
  }

  public BatchProcessingCollect addState(
      final long key, final UnifiedRecordValue recordValue, final RecordMetadata metadata) {
    applier.applyState(key, metadata.getValueType(), metadata.getLifeCycle(), recordValue);
    stateSize++;
    return this;
  }

  public BatchProcessingCollect addEvent(
      final long key, final UnifiedRecordValue recordValue, final RecordMetadata metadata) {
    final AppendEntry logAppendEntry = AppendEntry.of(key, metadata, snapshot(recordValue));
    toWrite.add(logAppendEntry);
    processSize++;
    return this;
  }

  public BatchProcessingCollect adResponse(
      final CommandApiValueLifeCycle lifeCycle,
      final long requestId,
      final UnifiedRecordValue recordValue) {
    final BrokerResponseWriter<UnifiedRecordValue> responseWriter =
        commandApiHandle.newResponse(lifeCycle, requestId, partitionId);
    responseWriter.setResponse(valueMapper.copyValue(lifeCycle, recordValue));
    this.responseWriter = Optional.of(responseWriter);
    return this;
  }

  public BatchProcessingCollect adErrorResponse(
      final long requestId, final int code, final String message) {
    final BrokerResponseWriter<UnifiedRecordValue> responseWriter =
        commandApiHandle.newResponse(null, requestId, partitionId);
    responseWriter.setError(code, message);
    this.responseWriter = Optional.of(responseWriter);
    return this;
  }

  public BatchProcessingCollect addSideEffect(final SideEffectProducer producer) {
    sideEffectProducers.add(producer);
    return this;
  }

  public void sendResponse() {
    responseWriter.ifPresent(commandApiHandle::sendResponse);
  }

  public boolean hasNext() {
    return !toProcess.isEmpty();
  }

  public BusinessLogRecord<?> next() {
    final BusinessLogRecord<?> logRecord = toProcess.removeFirst();
    if (logRecord instanceof TypedRecordReader) {
      // 初始命令已在日志中，不再以 skipped 形态重复补写
      return logRecord;
    }
    final RecordMetadata copyMetadata = logRecord.getMetadata().copy();
    final UnifiedRecordValue value = logRecord.getValue();

    // 处理器会原地修改 record.getValue()，这里直接序列化字节快照挂到待写队列，
    // 避免 valueMapper.copyValue() 造成的「new Record + 序列化 + 反序列化 + 再序列化」往返
    final AppendEntry logAppendEntry =
        AppendEntry.skipped(AppendEntry.of(logRecord.getKey(), copyMetadata, snapshot(value)));
    toWrite.add(logAppendEntry);
    return logRecord;
  }

  /** 将记录值直接序列化为独立字节快照，脱离源对象后续原地修改影响。 */
  private static BufferWriter snapshot(final BufferWriter source) {
    final int length = source.getLength();
    final UnsafeBuffer copied = new UnsafeBuffer(new byte[length]);
    if (length > 0) {
      source.write(copied, 0);
    }
    return new DirectBufferWriter().wrap(copied, 0, length);
  }

  public List<AppendEntry> waitWrite() {
    if (!toProcess.isEmpty()) {
      for (final BusinessLogRecord<?> logRecord : toProcess) {
        final AppendEntry logAppendEntry =
            RecordAppendEntryFactory.of(
                logRecord.getKey(), logRecord.getMetadata(), logRecord.getValue());
        toWrite.add(logAppendEntry);
      }
    }
    return toWrite;
  }

  public List<BusinessLogRecord<?>> waitProcess() {
    return new ArrayList<>(toProcess);
  }

  public List<SideEffectProducer> sideEffect() {
    return new ArrayList<>(sideEffectProducers);
  }

  public int processSize() {
    return processSize;
  }

  public int stateSize() {
    return stateSize;
  }

  @Override
  public void close() {
    reset();
  }
}
