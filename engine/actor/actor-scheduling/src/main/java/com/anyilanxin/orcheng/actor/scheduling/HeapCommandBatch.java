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
package com.anyilanxin.orcheng.actor.scheduling;

import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.utils.Either;
import java.util.*;
import java.util.function.Consumer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 基于堆内列表的 {@link CommandBatch} 可变实现。
 *
 * <p>每次 {@link #append} 都先征询 {@link CommandBatch.CapacityProbe}：探针拒绝时返回 {@link
 * BatchCapacityExceededException}、批次保持原样；接受时条目入列并累加字节数。小记录共享批内只增不改的连续字节 slab 与复用 {@link
 * UnsafeBuffer} 包装器，大幅降低每条命令的对象分配开销。非线程安全，限单个收集者使用。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class HeapCommandBatch implements CommandBatch {

  private static final int SLAB_CAPACITY = 512;
  private static final int MAX_SLAB_RECORD_BYTES = 256;

  private final List<CommandRecord> records = new ArrayList<>();
  private List<AppendEntry> unmodifiableEntries;
  private final CapacityProbe capacityProbe;
  private UnsafeBuffer scratchBuffer;
  private byte[] slab;
  private int slabPos;
  private int byteSize;

  /** 创建由 {@code capacityProbe} 把关容量的空批次。 */
  public HeapCommandBatch(final CapacityProbe capacityProbe) {
    this.capacityProbe = capacityProbe;
  }

  /** 返回探针恒拒的空批次（只读用途）。 */
  public static CommandBatch empty() {
    return new HeapCommandBatch((count, bytes) -> false);
  }

  /**
   * 物化并追加一条记录。
   *
   * @param key 记录 key，无 key 传 {@code -1}
   * @param sourceIndex 批内回指（本批第 N 条引发本条写入），无回指传 {@code -1}
   * @param metadata 记录元数据（域工厂构造）
   * @param valueWriter 记录值，入批时物化为独立字节拷贝
   * @return 超出容量时返回 {@link BatchCapacityExceededException}，成功返回右值
   */
  public Either<RuntimeException, Void> append(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter) {
    // 先按元数据与值的编码长度过探针，通过后才物化快照：被拒的记录不做拷贝；长度只算一次并复用
    final int valueLength = valueWriter.getLength();
    final int recordLength = metadata.getLength() + valueLength;

    if (!capacityProbe.test(records.size() + 1, byteSize + recordLength)) {
      return Either.left(
          new BatchCapacityExceededException(recordLength, records.size(), byteSize));
    }

    records.add(materializeRecord(key, sourceIndex, metadata, valueWriter, valueLength));
    byteSize += recordLength;
    return Either.right(null);
  }

  /** 无分配快速追加：超出容量直接返回 false，不构造异常对象。 */
  public boolean tryAppend(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter) {
    final int valueLength = valueWriter.getLength();
    final int recordLength = metadata.getLength() + valueLength;
    if (!capacityProbe.test(records.size() + 1, byteSize + recordLength)) {
      return false;
    }
    records.add(materializeRecord(key, sourceIndex, metadata, valueWriter, valueLength));
    byteSize += recordLength;
    return true;
  }

  private CommandRecord materializeRecord(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter,
      final int valueLength) {
    if (scratchBuffer == null) {
      scratchBuffer = new UnsafeBuffer();
    }
    if (valueLength <= MAX_SLAB_RECORD_BYTES) {
      if (slab == null || slab.length - slabPos < valueLength) {
        slab = new byte[SLAB_CAPACITY];
        slabPos = 0;
      }
      final int offset = slabPos;
      slabPos = offset + valueLength;
      return CommandRecord.materializeInto(
          key, sourceIndex, metadata, valueWriter, valueLength, scratchBuffer, slab, offset);
    }
    return CommandRecord.materializeInto(
        key,
        sourceIndex,
        metadata,
        valueWriter,
        valueLength,
        scratchBuffer,
        new byte[valueLength],
        0);
  }

  /** 返回批内记录的累计字节数。 */
  public int byteSize() {
    return byteSize;
  }

  @Override
  public Iterator<CommandRecord> iterator() {
    return records.iterator();
  }

  @Override
  public void forEach(final Consumer<? super CommandRecord> action) {
    records.forEach(action);
  }

  @Override
  public Spliterator<CommandRecord> spliterator() {
    return records.spliterator();
  }

  @Override
  public boolean isEmpty() {
    return records.isEmpty();
  }

  @Override
  public List<AppendEntry> entries() {
    if (unmodifiableEntries == null) {
      unmodifiableEntries = Collections.unmodifiableList(records);
    }
    return unmodifiableEntries;
  }
}
