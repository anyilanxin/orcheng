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
  private static final int INITIAL_ARENA_CAPACITY = 256 * 1024;
  private static final int MAX_RETAINED_ARENA_CAPACITY = 2 * 1024 * 1024;
  private static final int MAX_RETAINED_METADATA_POOL = 2_048;
  private static final UnsafeBuffer EMPTY_BUFFER = new UnsafeBuffer(new byte[0]);

  private record QueuedCommand(
      long key, RecordMetadata metadata, UnsafeBuffer buffer, int offset, int length) {}

  private BusinessLogRecord<?> initCommand;
  private final Deque<QueuedCommand> toProcess = new ArrayDeque<>();
  private final List<AppendEntry> toWrite = new ArrayList<>();
  private final CommandApiHandle commandApiHandle;
  private final List<BrokerResponseWriter<UnifiedRecordValue>> completedResponses =
      new ArrayList<>();
  private BrokerResponseWriter<UnifiedRecordValue> currentResponse;
  private final BusinessRepositoryAppliers applier;
  private final int partitionId;
  private int processSize = 0;
  private int stateSize = 0;
  private final RecordValueMapper valueMapper = DefaultRecordValueMapper.getInstance();

  /** 批内顺序复用字节槽：addEvent/addCommand 快照直接写入，reset() 归零复用，免 3M+ 次 byte[] 分配。 */
  private UnsafeBuffer snapshotArena = new UnsafeBuffer(new byte[INITIAL_ARENA_CAPACITY]);

  private int arenaOffset = 0;

  /** 批内复用 RecordMetadata 池：每个事务结束 reset() 归零游标，免去每实例数十次 RecordMetadata 对象图分配。 */
  private final List<RecordMetadata> metadataPool = new ArrayList<>(64);

  private int metadataCursor = 0;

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
    completedResponses.clear();
    currentResponse = null;
    sideEffectProducers.clear();
    if (snapshotArena.capacity() > MAX_RETAINED_ARENA_CAPACITY) {
      snapshotArena = new UnsafeBuffer(new byte[INITIAL_ARENA_CAPACITY]);
    }
    arenaOffset = 0;
    if (metadataPool.size() > MAX_RETAINED_METADATA_POOL) {
      metadataPool.subList(MAX_RETAINED_METADATA_POOL, metadataPool.size()).clear();
    }
    metadataCursor = 0;
  }

  /** 借出一条已重置的 RecordMetadata，生命周期与本批一致（直至 tryAppend 序列化完成与 reset）。 */
  public RecordMetadata borrowMetadata() {
    final RecordMetadata metadata;
    if (metadataCursor < metadataPool.size()) {
      metadata = metadataPool.get(metadataCursor++);
      metadata.reset();
    } else {
      metadata = new RecordMetadata();
      metadataPool.add(metadata);
      metadataCursor++;
    }
    return metadata;
  }

  public BatchProcessingCollect addInitCommand(final BusinessLogRecord<?> logRecord) {
    reset();
    processSize++;
    initCommand = logRecord;
    return this;
  }

  /** 合批场景下开始下一条命令：保留已累积的 toWrite / responses / sideEffects / 字节槽，仅重置单条命令计数与队列。 */
  public BatchProcessingCollect startNextCommand(final BusinessLogRecord<?> logRecord) {
    initCommand = logRecord;
    toProcess.clear();
    processSize = 1;
    stateSize = 0;
    currentResponse = null;
    return this;
  }

  /**
   * 结束合批中的当前命令：归档响应并将受 {@code maxBatch} 截断的剩余待处理命令转入 {@code toWrite}。
   *
   * @return {@code true} 表示当前命令发生了 {@code maxBatch} 溢出，调用方应结束本组提交以保证因果顺序
   */
  public boolean finishCommand() {
    if (currentResponse != null) {
      completedResponses.add(currentResponse);
      currentResponse = null;
    }
    boolean overflowed = false;
    if (initCommand != null && !(initCommand instanceof TypedRecordReader)) {
      toWrite.add(
          RecordAppendEntryFactory.of(
              initCommand.getKey(), initCommand.getMetadata(), initCommand.getValue()));
      initCommand = null;
      overflowed = true;
    }
    if (!toProcess.isEmpty()) {
      for (final QueuedCommand queued : toProcess) {
        final DirectBufferWriter snapshotWriter =
            new DirectBufferWriter().wrap(queued.buffer(), queued.offset(), queued.length());
        toWrite.add(AppendEntry.of(queued.key(), queued.metadata(), snapshotWriter));
      }
      toProcess.clear();
      overflowed = true;
    }
    return overflowed;
  }

  public int writeSize() {
    return toWrite.size();
  }

  public int arenaBytesUsed() {
    return arenaOffset;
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
    // EVENT 记录不经主引擎 processNextEvent 再次执行（重放与 Sink 均不看 skipProcessing 位），
    // 标记 skipped 后主引擎可凭 1 字节标志直接跳过，省去全量 RecordMetadata 反序列化
    final AppendEntry logAppendEntry =
        AppendEntry.skipped(AppendEntry.of(key, metadata, snapshot(recordValue)));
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
    // 直接序列化为独立字节快照，省去 copyValue 的整对象分配、反序列化与发送侧二次序列化
    responseWriter.setRawResponse(new UnsafeBuffer(recordValue.toSnapshotBytes()));
    this.currentResponse = responseWriter;
    return this;
  }

  public BatchProcessingCollect adErrorResponse(
      final long requestId, final int code, final String message) {
    final BrokerResponseWriter<UnifiedRecordValue> responseWriter =
        commandApiHandle.newResponse(null, requestId, partitionId);
    responseWriter.setError(code, message);
    this.currentResponse = responseWriter;
    return this;
  }

  public BatchProcessingCollect addSideEffect(final SideEffectProducer producer) {
    sideEffectProducers.add(producer);
    return this;
  }

  public void sendResponse() {
    for (int i = 0, size = completedResponses.size(); i < size; i++) {
      commandApiHandle.sendResponse(completedResponses.get(i));
    }
    if (currentResponse != null) {
      commandApiHandle.sendResponse(currentResponse);
    }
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
    // 批内即刻消费的内部跟随命令不再以 skipped 形态落盘 Raft：
    // 1) 主引擎与重放均跳过非 EVENT 记录（重放仅应用 EVENT）；
    // 2) RDBMS Sink 仅订阅 EVENT；
    // 3) 若受 maxBatch 截断未能在本批消费，finishCommand()/waitWrite() 仍会以正常非 skipped 命令写入日志续跑。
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
