/*
 * Copyright 2017-present Open Networking Foundation
 * Copyright © 2020 camunda services GmbH (info@camunda.com)
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.cluster.raft.journal.file;

import static com.anyilanxin.orcheng.cluster.raft.journal.file.SegmentedJournal.ASQN_IGNORE;

import com.anyilanxin.orcheng.cluster.raft.journal.CorruptedJournalException;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalException.InvalidAsqn;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalException.InvalidChecksum;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalException.InvalidIndex;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalException.SegmentFull;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalRecord;
import com.anyilanxin.orcheng.cluster.raft.journal.record.*;
import com.anyilanxin.orcheng.cluster.raft.journal.util.ChecksumGenerator;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.utils.Either;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Segment writer. */
final class SegmentWriter {

  private static final Logger LOG = LoggerFactory.getLogger(SegmentWriter.class);

  // 写映射：attach 前为 null（装载期在堆缓冲上初始化游标，首次读写前由 Segment 懒建映射后 attach）
  private MappedByteBuffer buffer;
  private final Segment segment;
  private final JournalIndex index;
  private final long firstIndex;
  private final long firstAsqn;
  private long lastAsqn;

  // volatile：lastEntry/lastEntryPosition/appendedBytes 会被读线程与刷盘线程经由
  // Segment#lastIndex/size 跨线程读取；ByteBuffer 自身的 position 无可见性保证，故镜像维护
  private volatile @Nullable JournalRecord lastEntry;
  private volatile int lastEntryPosition;
  private volatile int appendedBytes;
  private final JournalRecordReaderUtil recordUtil;
  private final ChecksumGenerator checksumGenerator = new ChecksumGenerator();
  private final JournalRecordSerializer serializer = new BinaryJournalRecordSerializer();
  private final MutableDirectBuffer writeBuffer = new UnsafeBuffer();
  private final int descriptorLength;
  private final JournalMetrics metrics;

  /**
   * 两阶段构造·阶段一：在装载期缓冲（堆或映射的只读视图均可）上恢复游标——jump 到末条或全段扫描，固化 lastEntry / lastEntryPosition /
   * appendedBytes。此阶段不做任何写操作依赖（resetPartiallyWrittenEntry 的 markAsIgnored
   * 落在装载缓冲上、随缓冲丢弃——该标记重启装载时会重建，丢失无害）。
   */
  SegmentWriter(
      final ByteBuffer initBuffer,
      final int initBufferBaseOffset,
      final java.util.function.Supplier<ByteBuffer> fullBufferSupplier,
      final Segment segment,
      final JournalIndex index,
      final long lastWrittenAsqn,
      final JournalMetrics metrics) {
    this.segment = segment;
    descriptorLength = segment.descriptor().encodingLength();
    recordUtil = new JournalRecordReaderUtil(serializer);
    this.index = index;
    firstIndex = segment.index();
    firstAsqn = lastWrittenAsqn + 1;
    lastAsqn = lastWrittenAsqn;
    lastEntryPosition = segment.descriptor().lastPosition();
    this.metrics = metrics;
    if (lastEntryPosition > 0) {
      LOG.trace(
          "Found lastEntryPosition {} and lastIndex {} in descriptor.",
          lastEntryPosition,
          segment.descriptor().lastIndex());
      // jump to last entry
      jumpToLastEntry(
          initBuffer,
          initBufferBaseOffset,
          lastEntryPosition,
          segment.descriptor().lastIndex(),
          fullBufferSupplier);
    } else {
      LOG.trace(
          "Found not info about last entry in descriptor. Scanning the segment to reset the writer.");
      // iterate over all entries
      final ByteBuffer fullBuffer =
          initBufferBaseOffset == 0
              ? initBuffer
              : java.util.Objects.requireNonNull(fullBufferSupplier).get();
      reset(fullBuffer, 0, false);
    }
    // 拷贝末条记录为独立小切片，避免 lastEntry 钉住整段 32–128 MiB 的 initBuffer 堆数组
    if (lastEntry != null && lastEntry.serializedRecord().byteArray() == null) {
      lastEntry = compactCopy(lastEntry);
    }
  }

  /** 两阶段构造·阶段二：挂接写映射（Segment 懒建映射后调用），并把映射游标对齐到已恢复的追加位置。 追加/截断之前必须完成。 */
  void attachBuffer(final MappedByteBuffer mapped) {
    buffer = mapped;
    writeBuffer.wrap(mapped);
    mapped.position(appendedBytes + descriptorLength);
  }

  /** 解除写映射引用并在 unmap 前将 {@code lastEntry} 转为堆上副本，避免悬空内存访问。 */
  void detachBuffer() {
    buffer = null;
    writeBuffer.wrap(0, 0);
    final JournalRecord currentLast = lastEntry;
    if (currentLast != null && currentLast.serializedRecord().byteArray() == null) {
      lastEntry = compactCopy(currentLast);
    }
  }

  /** 写映射是否已挂接（未挂接时只可查询游标，不可追加/截断） */
  boolean isBufferAttached() {
    return buffer != null;
  }

  long getLastIndex() {
    return lastEntry != null ? lastEntry.index() : segment.index() - 1;
  }

  int getLastEntryPosition() {
    return lastEntryPosition;
  }

  int getAppendedBytes() {
    return appendedBytes;
  }

  long getNextIndex() {
    if (lastEntry != null) {
      return lastEntry.index() + 1;
    } else {
      return firstIndex;
    }
  }

  long getLastAsqn() {
    return lastAsqn;
  }

  /** 追加来自 leader 的既有记录，并以其校验和复核重算结果。 */
  Either<SegmentFull, JournalRecord> append(final JournalRecord record) {
    final var entryIndex = record.index();
    final var asqn = record.asqn();
    final var recordDataWriter = DirectBufferWriter.writerFor(record.data());
    final var expectedChecksum = record.checksum();

    verifyAsqnIsIncreasing(asqn);
    verifyNoIndexGap(entryIndex, getNextIndex());

    final int startPosition = buffer.position();
    final int frameLength = FrameUtil.getLength();
    final int metadataLength = serializer.getMetadataLength();

    final var writeResult =
        writeRecord(
            entryIndex, asqn, startPosition + frameLength + metadataLength, recordDataWriter);

    return tryFinalizeAppend(
        expectedChecksum, startPosition, frameLength, metadataLength, writeResult);
  }

  Either<SegmentFull, JournalRecord> append(final long asqn, final BufferWriter recordDataWriter) {
    return append(getNextIndex(), asqn, recordDataWriter, null);
  }

  private Either<SegmentFull, JournalRecord> append(
      final Long entryIndex,
      final long asqn,
      final BufferWriter recordDataWriter,
      final @Nullable Long expectedChecksum) {

    verifyAsqnIsIncreasing(asqn);
    verifyNoIndexGap(entryIndex, getNextIndex());

    final int startPosition = buffer.position();
    final int frameLength = FrameUtil.getLength();
    final int metadataLength = serializer.getMetadataLength();

    final var writeResult =
        writeRecord(
            entryIndex, asqn, startPosition + frameLength + metadataLength, recordDataWriter);

    return tryFinalizeAppend(
        expectedChecksum, startPosition, frameLength, metadataLength, writeResult);
  }

  Either<SegmentFull, JournalRecord> append(
      final long expectedChecksum, final byte[] serializedRecord) {

    final int startPosition = buffer.position();
    final int frameLength = FrameUtil.getLength();
    final int recordLength = serializedRecord.length;
    final int metadataLength = serializer.getMetadataLength();

    if (startPosition + frameLength + metadataLength + recordLength > buffer.capacity()) {
      return Either.left(new SegmentFull("Not enough space to write record"));
    }

    // 写入映射缓冲前先校验校验和、asqn 与索引连续性，避免非法记录污染已映射页
    final UnsafeBuffer incomingBuffer = new UnsafeBuffer(serializedRecord);
    final long checksum = checksumGenerator.compute(incomingBuffer, 0, recordLength);
    if (expectedChecksum != checksum) {
      throw new InvalidChecksum(
          String.format(
              "Failed to append record. Checksum %d does not match the expected %d.",
              checksum, expectedChecksum));
    }
    final var incomingData = serializer.readData(incomingBuffer, 0);
    verifyAsqnIsIncreasing(incomingData.asqn());
    verifyNoIndexGap(incomingData.index(), getNextIndex());

    // write serialized JournalRecordData
    writeBuffer.putBytes(startPosition + frameLength + metadataLength, serializedRecord);

    final var record =
        finalizeAppend(expectedChecksum, startPosition, frameLength, metadataLength, recordLength);
    return Either.right(record);
  }

  private void verifyAsqnIsIncreasing(final long asqn) {
    if (asqn != SegmentedJournal.ASQN_IGNORE && asqn <= lastAsqn) {
      throw new InvalidAsqn(
          String.format(
              "The records asqn is not big enough. Expected it to be bigger than %d but was %d",
              lastAsqn, asqn));
    }
  }

  private static void verifyNoIndexGap(final Long entryIndex, final long nextIndex) {
    // If the entry's index is not the expected next index in the segment, fail the append.
    if (entryIndex != nextIndex) {
      throw new InvalidIndex(
          String.format(
              "The record index is not sequential. Expected the next index to be %d, but the record to append has index %d",
              nextIndex, entryIndex));
    }
  }

  private Either<SegmentFull, JournalRecord> tryFinalizeAppend(
      final @Nullable Long expectedChecksum,
      final int startPosition,
      final int frameLength,
      final int metadataLength,
      final Either<SegmentFull, Integer> writeResult) {
    return writeResult
        .map(recordLength ->
            finalizeAppend(
                expectedChecksum, startPosition, frameLength, metadataLength, recordLength))
        .mapLeft(segmentFull -> {
          buffer.position(startPosition);
          syncAppendedBytes();
          return segmentFull;
        });
  }

  /**
   * Writes record metadata and header. Update lastWrittenEntry. Update JournalIndex
   *
   * @return the written entry (equal to lastEntry) but guaranteed to be non-null
   */
  private JournalRecord finalizeAppend(
      final @Nullable Long expectedChecksum,
      final int startPosition,
      final int frameLength,
      final int metadataLength,
      final int recordLength) {
    final long checksum =
        checksumGenerator.compute(
            writeBuffer, startPosition + frameLength + metadataLength, recordLength);

    if (expectedChecksum != null && expectedChecksum != checksum) {
      buffer.position(startPosition);
      syncAppendedBytes();
      throw new InvalidChecksum(
          String.format(
              "Failed to append record. Checksum %d does not match the expected %d.",
              checksum, expectedChecksum));
    }

    writeMetadata(startPosition, frameLength, recordLength, checksum);

    final int nextEntryOffset = startPosition + frameLength + metadataLength + recordLength;
    invalidateNextEntry(nextEntryOffset);

    final int entryLength = frameLength + metadataLength + recordLength;

    final JournalRecord record;
    try {
      final var metadata = serializer.readMetadata(writeBuffer, startPosition + frameLength);
      final var data =
          serializer.readData(writeBuffer, startPosition + frameLength + metadataLength);
      verifyAsqnIsIncreasing(data.asqn());
      verifyNoIndexGap(data.index(), getNextIndex());

      // 先写提交版本字节，再发布 appendedBytes（volatile）与 lastEntry（volatile）：
      // 1. 防止并发 DelayedFlusher 在版本字节仍为 0 时推进 lastFlushedPosition，导致后续刷盘跳过 msync；
      // 2. 确保读到新 lastIndex 时 writeEnd 与版本字节均已就绪。
      FrameUtil.writeVersion(buffer, startPosition);
      buffer.position(startPosition + entryLength);
      syncAppendedBytes();

      record =
          publishLastWrittenEntry(
              startPosition, frameLength, metadataLength, recordLength, metadata, data);
    } catch (final Throwable t) {
      FrameUtil.markAsIgnored(buffer, startPosition);
      buffer.position(startPosition);
      syncAppendedBytes();
      segment.markTruncated(startPosition);
      throw t;
    }

    metrics.observeAppend(entryLength);
    return record;
  }

  private JournalRecord publishLastWrittenEntry(
      final int startPosition,
      final int frameLength,
      final int metadataLength,
      final int recordLength,
      final JournalRecordMetadata metadata,
      final JournalRecordData data) {
    final JournalRecord persisted =
        new PersistedJournalRecord(
            metadata,
            data,
            new UnsafeBuffer(
                writeBuffer, startPosition + frameLength + metadataLength, recordLength),
            frameLength + metadataLength + recordLength);
    index.index(persisted, startPosition);
    lastEntryPosition = startPosition;
    updateLastAsqn(persisted.asqn());
    lastEntry = persisted;
    return persisted;
  }

  private void updateLastAsqn(final long asqn) {
    lastAsqn = asqn != ASQN_IGNORE ? asqn : lastAsqn;
  }

  private void writeMetadata(
      final int startPosition, final int frameLength, final int recordLength, final long checksum) {
    final JournalRecordMetadata recordMetadata = new JournalRecordMetadata(checksum, recordLength);
    serializer.writeMetadata(recordMetadata, writeBuffer, startPosition + frameLength);
  }

  private Either<SegmentFull, Integer> writeRecord(
      final long index, final long asqn, final int offset, final BufferWriter recordDataWriter) {
    return serializer
        .writeData(index, asqn, recordDataWriter, writeBuffer, offset)
        .mapLeft(e -> new SegmentFull("Not enough space to write record"));
  }

  private void invalidateNextEntry(final int position) {
    if (position >= buffer.capacity()) {
      return;
    }

    FrameUtil.markAsIgnored(buffer, position);
  }

  private void jumpToLastEntry(
      final ByteBuffer initBuffer,
      final int baseOffset,
      final int lastPosition,
      final long lastIndex,
      final java.util.function.Supplier<ByteBuffer> fullBufferSupplier) {
    try {
      final int relativePosition = lastPosition - baseOffset;
      if (relativePosition < 0 || relativePosition >= initBuffer.limit()) {
        reset(fullBufferOrSelf(initBuffer, baseOffset, fullBufferSupplier), 0, false);
        return;
      }
      initBuffer.position(relativePosition);
      initBuffer.mark();
      if (!FrameUtil.hasValidVersion(initBuffer)) {
        // last position in the descriptor and last entry in the segment does not match. This might
        // be a corruption or a race condition between updating the description and flushing the
        // segment. To simplify the handling, we switch to scanning the whole segment.
        reset(fullBufferOrSelf(initBuffer, baseOffset, fullBufferSupplier), 0, false);
      } else {
        // Here normally we expect to jump to last entry directly. But to handle the case where new
        // entries where written after descriptor was updated, iterate until the end.
        long nextIndex = lastIndex;
        while (FrameUtil.hasValidVersion(initBuffer)) {
          advanceToNextEntry(initBuffer, baseOffset, nextIndex);
          nextIndex++;
        }
      }
    } catch (final Exception e) {
      /*
      Exception can occur if
      - the last entry is corrupted
      - the last entry read does not have the expected index
       To simplify handling of such cases, reset the writer by scanning the whole segment.
      */
      LOG.trace(
          "Failed to read last entry from the given lastEntryPosition {}."
              + "Scanning the segment to reset the writer.",
          lastPosition,
          e);
      reset(fullBufferOrSelf(initBuffer, baseOffset, fullBufferSupplier), 0, false);
    }
  }

  private static ByteBuffer fullBufferOrSelf(
      final ByteBuffer initBuffer,
      final int baseOffset,
      final java.util.function.Supplier<ByteBuffer> fullBufferSupplier) {
    return baseOffset == 0
        ? initBuffer
        : java.util.Objects.requireNonNull(fullBufferSupplier).get();
  }

  // Reads the current entry and advance the buffer position to the start of next entry.
  private void advanceToNextEntry(
      final ByteBuffer initBuffer, final int baseOffset, final long nextIndex) {
    final int position = baseOffset + initBuffer.position();
    FrameUtil.readVersion(initBuffer);
    lastEntry = recordUtil.read(initBuffer, nextIndex, FrameUtil.getLength());
    updateLastAsqn(lastEntry.asqn());
    lastEntryPosition = position;
    index.index(lastEntry, position);
    initBuffer.mark();
    syncAppendedBytes(initBuffer, baseOffset);
  }

  private JournalRecord compactCopy(final JournalRecord source) {
    final var rawSource = source.serializedRecord();
    final byte[] rawBytes = new byte[rawSource.capacity()];
    rawSource.getBytes(0, rawBytes);
    final var compactRaw = new UnsafeBuffer(rawBytes);
    final var metadata = new JournalRecordMetadata(source.checksum(), rawBytes.length);
    final var data = serializer.readData(compactRaw, 0);
    return new PersistedJournalRecord(metadata, data, compactRaw, source.size());
  }

  private void reset(
      final ByteBuffer initBuffer, final long index, final boolean detectCorruption) {
    long nextIndex = firstIndex;

    initBuffer.position(descriptorLength);
    initBuffer.mark();
    int position = initBuffer.position();
    try {
      while ((index == 0 || nextIndex <= index) && FrameUtil.hasValidVersion(initBuffer)) {
        advanceToNextEntry(initBuffer, 0, nextIndex);
        nextIndex++;
        position = initBuffer.position();
      }
    } catch (final BufferUnderflowException e) {
      // Reached end of the segment
    } catch (final CorruptedJournalException e) {
      if (detectCorruption) {
        throw e;
      }
      resetPartiallyWrittenEntry(initBuffer, e, position);
    } finally {
      initBuffer.reset();
      syncAppendedBytes(initBuffer, 0);
    }
  }

  private void resetPartiallyWrittenEntry(
      final ByteBuffer initBuffer, final CorruptedJournalException e, final int position) {
    LOG.debug(
        "{} Found a corrupted or partially written entry at position {}. Considering it as a partially written entry and resetting the position.",
        e.getMessage(),
        position);
    FrameUtil.markAsIgnored(initBuffer, position);
    initBuffer.position(position);
    initBuffer.mark();
    syncAppendedBytes(initBuffer, 0);
  }

  /** 把初始化缓冲游标同步到 volatile 镜像（追加字节 = 文件绝对偏移 − 描述符长度） */
  private void syncAppendedBytes(final ByteBuffer initBuffer, final int baseOffset) {
    appendedBytes = baseOffset + initBuffer.position() - descriptorLength;
  }

  /** 把写映射游标同步到 volatile 镜像，必须在每次移动 buffer 游标后调用（attach 后的写路径专用）。 */
  private void syncAppendedBytes() {
    appendedBytes = buffer.position() - descriptorLength;
  }

  void truncate(final long index) {
    // If the index is greater than or equal to the last index, skip the truncate.
    if (index >= getLastIndex()) {
      return;
    }

    // Reset the last entry.
    lastEntry = null;

    // Truncate the index.
    this.index.deleteAfter(index);
    lastAsqn = firstAsqn - 1;

    if (index < segment.index()) {
      buffer.position(descriptorLength);
      syncAppendedBytes();
      invalidateNextEntry(descriptorLength);
      segment.markTruncated(0);
    } else {
      final int previousLastPosition = lastEntryPosition;
      if (previousLastPosition > 0) {
        // There can be race condition between truncating the segment, updating the descriptor, and
        // flushing to disk. For safety, invalidate entry so that after a restart if the descriptor
        // contains the old entry then we switch to whole segment scan.
        invalidateNextEntry(previousLastPosition);
      }
      reset(buffer, index, true);
      final int truncatedPosition = buffer.position();
      invalidateNextEntry(truncatedPosition);
      segment.markTruncated(
          previousLastPosition > 0
              ? Math.min(previousLastPosition, truncatedPosition)
              : truncatedPosition);
    }
  }
}
