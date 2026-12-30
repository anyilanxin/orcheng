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

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;

import com.anyilanxin.orcheng.cluster.raft.journal.CheckedJournalException.FlushException;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalException;
import com.anyilanxin.orcheng.utils.FileUtil;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.agrona.IoUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Log segment.
 *
 * @author <a href="http://github.com/kuujo">Jordan Halterman</a>
 */
final class Segment implements AutoCloseable, FlushableSegment {

  private static final ByteOrder ENDIANNESS = ByteOrder.LITTLE_ENDIAN;
  private static final Logger LOG = LoggerFactory.getLogger(Segment.class);

  private final SegmentFile file;
  private volatile SegmentDescriptor descriptor;
  private final SegmentDescriptorSerializer descriptorSerializer;
  private final JournalIndex index;
  private final SegmentWriter writer;
  private final Set<SegmentReader> readers = Sets.newConcurrentHashSet();
  // 懒映射：装载期在堆缓冲上恢复游标后即释放映射，首次读写（追加/建读/刷盘）时经 ensureMapped 重建
  private volatile MappedByteBuffer buffer;
  private final FileChannel channel;
  private final JournalMetrics metrics;

  // 范围刷盘水位（绝对文件偏移，已刷盘至该位置之前）；flush() 由 SegmentedJournal#flushLock 串行化
  private static final int FLUSH_PAGE_SIZE = 4096;
  private volatile int lastFlushedPosition;
  private final AtomicBoolean descriptorDirty = new AtomicBoolean(true);

  // This needs to be volatile in case the flushing is asynchronous
  private volatile boolean open = true;
  // This need to be volatile because both the writer and the readers access it concurrently
  private volatile boolean markedForDeletion = false;

  Segment(
      final SegmentFile file,
      final SegmentDescriptor descriptor,
      final SegmentDescriptorSerializer descriptorSerializer,
      final ByteBuffer initBuffer,
      final int initBufferBaseOffset,
      final java.util.function.Supplier<ByteBuffer> fullBufferSupplier,
      final FileChannel channel,
      final long lastWrittenAsqn,
      final JournalIndex index,
      final JournalMetrics metrics) {
    this.file = file;
    this.descriptor = descriptor;
    this.descriptorSerializer = descriptorSerializer;
    this.channel = channel;
    this.index = index;
    this.metrics = metrics;
    this.writer =
        new SegmentWriter(
            initBuffer,
            initBufferBaseOffset,
            fullBufferSupplier,
            this,
            index,
            lastWrittenAsqn,
            metrics);
  }

  /** 确保写映射就绪（懒建：装载后首次读写时按描述符声明容量映射并挂接 writer）。 建好后常驻直至关闭或显式释放。 */
  private MappedByteBuffer ensureMapped() {
    final MappedByteBuffer current = buffer;
    if (current != null) {
      return current;
    }
    synchronized (this) {
      if (buffer == null) {
        checkOpen();
        try {
          final MappedByteBuffer mapped =
              channel.map(FileChannel.MapMode.READ_WRITE, 0, descriptor.maxSegmentSize());
          mapped.order(ENDIANNESS);
          writer.attachBuffer(mapped);
          buffer = mapped;
        } catch (final IOException e) {
          throw new JournalException("segment %s 的数据映射建立失败".formatted(file.file().getName()), e);
        }
      }
      return buffer;
    }
  }

  /** 释放数据映射（装载完成后对历史段调用；游标已固化，首次读写时自动重建）。未建映射时无操作。 */
  void releaseMapping() {
    synchronized (this) {
      if (buffer != null) {
        writer.detachBuffer();
        IoUtil.unmap(buffer);
        buffer = null;
      }
    }
  }

  /**
   * Returns the segment ID.
   *
   * @return The segment ID.
   */
  long id() {
    return descriptor.id();
  }

  /**
   * Returns the segment's starting index.
   *
   * @return The segment's starting index.
   */
  long index() {
    return descriptor.index();
  }

  /**
   * Returns the last index in the segment.
   *
   * @return The last index in the segment.
   */
  @Override
  public long lastIndex() {
    return writer.getLastIndex();
  }

  /**
   * It's safe to sync a buffer via {@link MappedByteBuffer#force()} even after it has been unmapped
   * (e.g. via {@link IoUtil#unmap(ByteBuffer)}.
   *
   * <p>Calling {@code msync} or {@code FlushViewOfFile} on pages which are not mapped returns an
   * error, but does not generate a SIGSEGV nor a SIGBUS. Instead, it returns an error code.
   *
   * <p>We verified that on OpenJDK, this is handled by throwing an {@link UncheckedIOException}
   * with a message about being unable to allocate memory. There are no other exceptions (other than
   * the usual suspects, like null pointers) possible, so it's safe to assume that if we get such an
   * error on calling {@link MappedByteBuffer#force()}, but the segment is closed/deleted, then we
   * can safely ignore it (as flushing doesn't matter in that case).
   *
   * <p>{@inheritDoc}
   *
   * @throws FlushException if the operation failed but the segment is live
   */
  @Override
  public void flush() throws FlushException {
    final long lastIndex = lastIndex();

    try (final var ignored = metrics.observeSegmentFlush()) {
      final MappedByteBuffer mapped = ensureMapped();
      final int descriptorLength = descriptor.encodingLength();
      final int writeEnd =
          Math.min(
              mapped.capacity(),
              descriptorLength + writer.getAppendedBytes() + FrameUtil.getLength());
      final int prevFlushed = lastFlushedPosition;
      final boolean flushDataRange = writeEnd > prevFlushed;
      final int flushStart = (prevFlushed / FLUSH_PAGE_SIZE) * FLUSH_PAGE_SIZE;
      final boolean dataRangeCoversDescriptor = flushDataRange && flushStart == 0;
      if (dataRangeCoversDescriptor) {
        // 先清脏标再刷盘：若刷盘期间 Raft 线程并发 updateDescriptor() 置脏，脏标不会被尾部覆盖清零
        descriptorDirty.set(false);
      } else if (descriptorDirty.compareAndSet(true, false)) {
        try {
          mapped.force(0, descriptorLength);
        } catch (final RuntimeException | Error e) {
          descriptorDirty.set(true);
          throw e;
        }
      }
      if (flushDataRange) {
        try {
          mapped.force(flushStart, writeEnd - flushStart);
        } catch (final RuntimeException | Error e) {
          if (dataRangeCoversDescriptor) {
            descriptorDirty.set(true);
          }
          throw e;
        }
        lastFlushedPosition = writeEnd;
      }
    } catch (final UncheckedIOException e) {
      if (isOpen()) {
        throw new FlushException(e.getCause());
      }

      LOG.debug("Flushing failed on a closed or deleted segment, and will be ignored");
      return;
    } catch (final InternalError e) {
      // 映射失效时 force 也可能抛 InternalError（见 SegmentLoader 的同款处理）
      if (isOpen()) {
        throw new FlushException(
            new IOException("Segment buffer mapping became invalid during flush", e));
      }

      LOG.debug("Flushing failed on a closed or deleted segment, and will be ignored");
      return;
    }

    LOG.trace(
        "Flushed segment {} from index {} to index {}",
        descriptor.id(),
        descriptor.index(),
        lastIndex);
  }

  /**
   * Returns the last application sequence number in the segment.
   *
   * @return The last application sequence number in the segment.
   */
  long lastAsqn() {
    return writer.getLastAsqn();
  }

  /**
   * Returns the total bytes of records appended to this segment, excluding the descriptor.
   *
   * <p>For closed segments this value is stable after recovery; for the currently-active segment it
   * advances as new entries are appended.
   *
   * @return the appended bytes in this segment
   */
  int appendedBytes() {
    return writer.getAppendedBytes();
  }

  /**
   * Returns the segment file.
   *
   * @return The segment file.
   */
  SegmentFile file() {
    return file;
  }

  /**
   * Returns the segment descriptor.
   *
   * @return The segment descriptor.
   */
  SegmentDescriptor descriptor() {
    return descriptor;
  }

  /**
   * Returns the segment writer.
   *
   * @return The segment writer.
   */
  SegmentWriter writer() {
    checkOpen();
    ensureMapped();
    return writer;
  }

  /**
   * Creates a new segment reader.
   *
   * @param verifyChecksum 读取记录时是否重算并比对 CRC 校验和
   * @return A new segment reader.
   */
  SegmentReader createReader(final boolean verifyChecksum) {
    synchronized (this) {
      checkOpen();
      final SegmentReader reader =
          new SegmentReader(
              ensureMapped().asReadOnlyBuffer().position(0).order(ENDIANNESS),
              this,
              index,
              verifyChecksum);
      readers.add(reader);
      return reader;
    }
  }

  /**
   * Removes the reader from this segment.
   *
   * @param reader the closed reader
   */
  void onReaderClosed(final SegmentReader reader) {
    synchronized (this) {
      readers.remove(reader);
      if (markedForDeletion && readers.isEmpty()) {
        safeDelete();
      }
    }
  }

  /** Checks whether the segment is open. */
  private void checkOpen() {
    checkState(open, "Segment not open");
  }

  /**
   * Returns a boolean indicating whether the segment is open.
   *
   * @return indicates whether the segment is open
   */
  boolean isOpen() {
    return open;
  }

  /** Closes the segment. */
  @Override
  public void close() {
    synchronized (this) {
      open = false;
      readers.forEach(SegmentReader::close);
      releaseMapping();
      closeChannelQuietly();
    }
  }

  /** Deletes the segment. */
  void delete() {
    synchronized (this) {
      open = false;
      markForDeletion();
      if (readers.isEmpty()) {
        safeDelete();
      }
    }
  }

  private void safeDelete() {
    if (!readers.isEmpty()) {
      throw new JournalException(
          String.format(
              "Cannot delete segment file. There are %d readers referring to this segment.",
              readers.size()));
    }
    try {
      // JournalRecordReaderUtil.read 已将记录体部拷贝至堆数组，且进入本方法时 readers 为空并持有 Segment 锁，
      // 此时立即解除映射可杜绝 G1 不触发 Old GC 导致 mapped 缓冲单调泄漏，也不会引发 SIGSEGV。
      releaseMapping();
      closeChannelQuietly();
      Files.deleteIfExists(file.getFileMarkedForDeletion());
    } catch (final IOException e) {
      LOG.warn(
          "Could not delete segment {}. File to delete {}. This can lead to increased disk usage.",
          this,
          file.getFileMarkedForDeletion(),
          e);
    }
  }

  @Override
  public String toString() {
    return toStringHelper(this).add("id", id()).add("index", index()).toString();
  }

  private void markForDeletion() {
    if (markedForDeletion) {
      return;
    }

    final var target = file.getFileMarkedForDeletion();
    try {
      // 标记名是确定性的：reset 重建同编号 segment 后再次删除会命中同名旧标记，需覆盖
      FileUtil.moveDurably(file.file().toPath(), target, StandardCopyOption.REPLACE_EXISTING);
    } catch (final IOException e) {
      throw new JournalException(e);
    }
    markedForDeletion = true;
  }

  void updateDescriptor() {
    descriptor =
        descriptor.withUpdatedIndices(writer.getLastIndex(), writer.getLastEntryPosition());
    descriptorSerializer.writeTo(descriptor, ensureMapped());
    descriptorDirty.set(true);
  }

  void resetLastEntryInDescriptor() {
    descriptor = descriptor.reset();
    final MappedByteBuffer mapped = ensureMapped();
    descriptorSerializer.writeTo(descriptor, mapped);
    // flush immediately to prevent inconsistencies between descriptor and actual last written entry
    mapped.force(0, descriptor.encodingLength());
    descriptorDirty.set(false);
  }

  /** 截断后回退刷盘水位并标记描述符脏，确保下次 flush() 会强制刷盘无效标记字节与描述符。 */
  void markTruncated(final int position) {
    lastFlushedPosition = Math.min(lastFlushedPosition, Math.max(0, position));
    descriptorDirty.set(true);
  }

  int lastFlushedPosition() {
    return lastFlushedPosition;
  }

  private void closeChannelQuietly() {
    try {
      channel.close();
    } catch (final IOException e) {
      LOG.debug("Failed to close channel for segment {}", file.file().getName(), e);
    }
  }
}
