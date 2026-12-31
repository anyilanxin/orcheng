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
package com.anyilanxin.orcheng.cluster.dispatch;

import com.anyilanxin.orcheng.broker.client.admin.commandapi.AdminCommandApiHandle;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseWriter;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.protocol.admin.impl.AdminRecordMetadata;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.RecordAppendEntryFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.UnwrittenRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.admin.record.CommandApiValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.admin.AdminStoreAppliers;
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
  private AdminLogRecord<?> initCommand;
  private final Deque<QueuedCommand> toProcess = new ArrayDeque<>();
  private final List<AppendEntry> toWrite = new ArrayList<>();
  private final AdminCommandApiHandle commandApiHandle;
  private Optional<BrokerResponseWriter<UnifiedRecordValue>> responseWriter = Optional.empty();
  private final AdminStoreAppliers applier;
  private final int partitionId;
  private int processSize = 0;
  private int stateSize = 0;
  private final RecordValueMapper valueMapper = DefaultRecordValueMapper.getInstance();

  private final List<SideEffectProducer> sideEffectProducers = new ArrayList<>();

  private record QueuedCommand(long key, AdminRecordMetadata metadata, byte[] snapshotBytes) {}

  public BatchProcessingCollect(
      final AdminCommandApiHandle commandApiHandle,
      final AdminStoreAppliers applier,
      final int partitionId) {
    this.commandApiHandle = commandApiHandle;
    this.applier = applier;
    this.partitionId = partitionId;
  }

  public void reset() {
    initCommand = null;
    toProcess.clear();
    toWrite.clear();
    processSize = 0;
    stateSize = 0;
    responseWriter = Optional.empty();
    sideEffectProducers.clear();
  }

  public BatchProcessingCollect addInitCommand(final AdminLogRecord<?> logRecord) {
    reset();
    processSize++;
    initCommand = logRecord;
    return this;
  }

  public BatchProcessingCollect addCommand(
      final long key, final UnifiedRecordValue recordValue, final AdminRecordMetadata metadata) {
    // 入队即序列化为独立字节快照：隔离调用方后续原地修改，且出队写 skipped 日志免二次序列化
    toProcess.addLast(new QueuedCommand(key, metadata, recordValue.toSnapshotBytes()));
    processSize++;
    return this;
  }

  public BatchProcessingCollect addCommandWrite(
      final UnifiedRecordValue recordValue, final AdminRecordMetadata metadata) {
    final AppendEntry logAppendEntry =
        RecordAppendEntryFactory.ofRaw(metadata, recordValue.toSnapshotWriter());
    toWrite.add(logAppendEntry);
    processSize++;
    return this;
  }

  public BatchProcessingCollect addState(
      final long key, final UnifiedRecordValue recordValue, final AdminRecordMetadata metadata) {
    applier.applyState(key, metadata.getValueType(), metadata.getLifeCycle(), recordValue);
    stateSize++;
    return this;
  }

  public BatchProcessingCollect addEvent(
      final long key, final UnifiedRecordValue recordValue, final AdminRecordMetadata metadata) {
    final AppendEntry logAppendEntry =
        RecordAppendEntryFactory.ofRaw(key, metadata, recordValue.toSnapshotWriter());
    toWrite.add(logAppendEntry);
    processSize++;
    return this;
  }

  public BatchProcessingCollect adResponse(
      final CommandApiValueLifeCycle lifeCycle,
      final long requestId,
      final UnifiedRecordValue recordValue) {
    final BrokerResponseWriter<UnifiedRecordValue> responseWriter =
        commandApiHandle.newResponse(lifeCycle, requestId);
    // 直接序列化为独立字节快照，省去 copyValue 的整对象分配、反序列化与发送侧二次序列化
    responseWriter.setRawResponse(new UnsafeBuffer(recordValue.toSnapshotBytes()));
    this.responseWriter = Optional.of(responseWriter);
    return this;
  }

  public BatchProcessingCollect adErrorResponse(
      final long requestId, final int code, final String message) {
    final BrokerResponseWriter<UnifiedRecordValue> responseWriter =
        commandApiHandle.newResponse(null, requestId);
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
    return initCommand != null || !toProcess.isEmpty();
  }

  public AdminLogRecord<?> next() {
    if (initCommand != null) {
      final AdminLogRecord<?> logRecord = initCommand;
      initCommand = null;
      if (logRecord
          instanceof com.anyilanxin.orcheng.protocol.admin.impl.eventlog.TypedRecordReader) {
        // 日志读出的初始命令已在日志中，不再重复补写 skipped AppendEntry（避免 2x Raft 写放大）
        return logRecord;
      }
      final AdminRecordMetadata copyMetadata = logRecord.getMetadata().copy();
      final AppendEntry logAppendEntry =
          RecordAppendEntryFactory.ofRaw(
              logRecord.getKey(), copyMetadata, logRecord.getValue().toSnapshotWriter());
      toWrite.add(AppendEntry.skipped(logAppendEntry));
      return logRecord;
    }
    final QueuedCommand queued = toProcess.removeFirst();
    final UnsafeBuffer snapshotBuf = new UnsafeBuffer(queued.snapshotBytes());
    final DirectBufferWriter snapshotWriter =
        new DirectBufferWriter().wrap(snapshotBuf, 0, queued.snapshotBytes().length);
    // 直接复用入队字节快照挂入待写队列（不二次序列化、不 copyValue）
    toWrite.add(
        AppendEntry.skipped(
            RecordAppendEntryFactory.ofRaw(queued.key(), queued.metadata(), snapshotWriter)));
    final UnifiedRecordValue cachedValue =
        valueMapper.getCacheValue(queued.metadata().getLifeCycle());
    cachedValue.wrap(snapshotBuf, 0, queued.snapshotBytes().length);
    return new UnwrittenRecord(queued.key(), partitionId, cachedValue, queued.metadata());
  }

  public List<AppendEntry> waitWrite() {
    if (initCommand != null
        && !(initCommand
            instanceof com.anyilanxin.orcheng.protocol.admin.impl.eventlog.TypedRecordReader)) {
      toWrite.add(
          RecordAppendEntryFactory.ofRaw(
              initCommand.getKey(),
              initCommand.getMetadata(),
              initCommand.getValue().toSnapshotWriter()));
    }
    if (!toProcess.isEmpty()) {
      for (final QueuedCommand queued : toProcess) {
        final UnsafeBuffer snapshotBuf = new UnsafeBuffer(queued.snapshotBytes());
        final DirectBufferWriter snapshotWriter =
            new DirectBufferWriter().wrap(snapshotBuf, 0, queued.snapshotBytes().length);
        toWrite.add(RecordAppendEntryFactory.ofRaw(queued.key(), queued.metadata(), snapshotWriter));
      }
    }
    return toWrite;
  }

  public List<AdminLogRecord<?>> waitProcess() {
    final List<AdminLogRecord<?>> pending =
        new ArrayList<>(toProcess.size() + (initCommand != null ? 1 : 0));
    if (initCommand != null) {
      pending.add(initCommand);
    }
    for (final QueuedCommand queued : toProcess) {
      final UnifiedRecordValue value = valueMapper.getValue(queued.metadata().getLifeCycle());
      value.wrapOwned(queued.snapshotBytes());
      pending.add(new UnwrittenRecord(queued.key(), partitionId, value, queued.metadata()));
    }
    return pending;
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
