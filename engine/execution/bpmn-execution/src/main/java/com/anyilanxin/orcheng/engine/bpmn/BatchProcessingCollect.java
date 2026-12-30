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
  private static final int INITIAL_ARENA_CAPACITY = 64 * 1024;
  private static final int MAX_RETAINED_ARENA_CAPACITY = 1024 * 1024;
  private static final UnsafeBuffer EMPTY_BUFFER = new UnsafeBuffer(new byte[0]);

  private record QueuedCommand(
      long key, RecordMetadata metadata, UnsafeBuffer buffer, int offset, int length) {}

  private BusinessLogRecord<?> initCommand;
  private final Deque<QueuedCommand> toProcess = new ArrayDeque<>();
  private final List<AppendEntry> toWrite = new ArrayList<>();
  private final CommandApiHandle commandApiHandle;
  private Optional<BrokerResponseWriter<UnifiedRecordValue>> responseWriter = Optional.empty();
  private final BusinessRepositoryAppliers applier;
  private final int partitionId;
  private int processSize = 0;
  private int stateSize = 0;
  private final RecordValueMapper valueMapper = DefaultRecordValueMapper.getInstance();

  /** 批内顺序复用字节槽：addEvent/addCommand 快照直接写入，reset() 归零复用，免 3M+ 次 byte[] 分配。 */
  private UnsafeBuffer snapshotArena = new UnsafeBuffer(new byte[INITIAL_ARENA_CAPACITY]);

  private int arenaOffset = 0;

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
    initCommand = null;
    toProcess.clear();
    toWrite.clear();
    processSize = 0;
    stateSize = 0;
    responseWriter = Optional.empty();
    sideEffectProducers.clear();
    if (snapshotArena.capacity() > MAX_RETAINED_ARENA_CAPACITY) {
      snapshotArena = new UnsafeBuffer(new byte[INITIAL_ARENA_CAPACITY]);
    }
    arenaOffset = 0;
  }

  public BatchProcessingCollect addInitCommand(final BusinessLogRecord<?> logRecord) {
    reset();
    processSize++;
    initCommand = logRecord;
    return this;
  }

  public BatchProcessingCollect addCommand(
      final long key, final UnifiedRecordValue recordValue, final RecordMetadata metadata) {
    // 入队时一次性将 recordValue 序列化到批内字节槽：
    // 1) 隔离调用方后续对 recordValue 的原地修改；
    // 2) next() 出队直接复用此字节切片写 skipped 日志并反序列化到缓存对象，彻底消除 copyValue 与二次序列化。
    final int length = recordValue.getLength();
    final UnsafeBuffer buf;
    final int offset;
    if (length == 0) {
      buf = EMPTY_BUFFER;
      offset = 0;
    } else {
      buf = ensureArena(length);
      offset = arenaOffset;
      recordValue.write(buf, offset);
      arenaOffset = offset + length;
    }
    toProcess.addLast(new QueuedCommand(key, metadata, buf, offset, length));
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
    return initCommand != null || !toProcess.isEmpty();
  }

  public BusinessLogRecord<?> next() {
    if (initCommand != null) {
      final BusinessLogRecord<?> logRecord = initCommand;
      initCommand = null;
      if (logRecord instanceof TypedRecordReader) {
        // 初始命令已在日志中，不再以 skipped 形态重复补写
        return logRecord;
      }
      final RecordMetadata copyMetadata = logRecord.getMetadata().copy();
      final AppendEntry logAppendEntry =
          AppendEntry.skipped(
              AppendEntry.of(logRecord.getKey(), copyMetadata, snapshot(logRecord.getValue())));
      toWrite.add(logAppendEntry);
      return logRecord;
    }
    final QueuedCommand queued = toProcess.removeFirst();
    final DirectBufferWriter snapshotWriter =
        new DirectBufferWriter().wrap(queued.buffer(), queued.offset(), queued.length());
    // 复用入队时的字节快照挂入待写队列（不二次序列化、不拷贝只读 metadata）
    toWrite.add(
        AppendEntry.skipped(AppendEntry.of(queued.key(), queued.metadata(), snapshotWriter)));
    final UnifiedRecordValue cachedValue =
        valueMapper.getCacheValueForRead(queued.metadata().getLifeCycle());
    if (queued.length() > 0) {
      cachedValue.wrap(queued.buffer(), queued.offset(), queued.length());
    } else {
      cachedValue.reset();
    }
    return new UnwrittenRecord(queued.key(), partitionId, cachedValue, queued.metadata());
  }

  private UnsafeBuffer ensureArena(final int length) {
    if (length > snapshotArena.capacity() - arenaOffset) {
      final int nextCapacity = Math.max(snapshotArena.capacity() * 2, length);
      snapshotArena = new UnsafeBuffer(new byte[nextCapacity]);
      arenaOffset = 0;
    }
    return snapshotArena;
  }

  /** 将记录值直接序列化到批内独立字节切片，脱离源对象后续原地修改影响。 */
  private BufferWriter snapshot(final BufferWriter source) {
    final int length = source.getLength();
    if (length == 0) {
      return new DirectBufferWriter().wrap(EMPTY_BUFFER, 0, 0);
    }
    final UnsafeBuffer buf = ensureArena(length);
    final int offset = arenaOffset;
    source.write(buf, offset);
    arenaOffset = offset + length;
    return new DirectBufferWriter().wrap(buf, offset, length);
  }

  public List<AppendEntry> waitWrite() {
    if (initCommand != null && !(initCommand instanceof TypedRecordReader)) {
      toWrite.add(
          RecordAppendEntryFactory.of(
              initCommand.getKey(), initCommand.getMetadata(), initCommand.getValue()));
    }
    if (!toProcess.isEmpty()) {
      for (final QueuedCommand queued : toProcess) {
        final DirectBufferWriter snapshotWriter =
            new DirectBufferWriter().wrap(queued.buffer(), queued.offset(), queued.length());
        toWrite.add(AppendEntry.of(queued.key(), queued.metadata(), snapshotWriter));
      }
    }
    return toWrite;
  }

  public List<BusinessLogRecord<?>> waitProcess() {
    final List<BusinessLogRecord<?>> pending =
        new ArrayList<>(toProcess.size() + (initCommand != null ? 1 : 0));
    if (initCommand != null) {
      pending.add(initCommand);
    }
    for (final QueuedCommand queued : toProcess) {
      final UnifiedRecordValue value = valueMapper.getValue(queued.metadata().getLifeCycle());
      if (queued.length() > 0) {
        value.wrap(queued.buffer(), queued.offset(), queued.length());
      }
      pending.add(new UnwrittenRecord(queued.key(), partitionId, value, queued.metadata()));
    }
    return pending;
  }

  public List<SideEffectProducer> sideEffect() {
    return sideEffectProducers.isEmpty() ? List.of() : new ArrayList<>(sideEffectProducers);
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
