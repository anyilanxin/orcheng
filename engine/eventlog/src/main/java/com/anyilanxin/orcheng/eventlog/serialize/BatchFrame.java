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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.eventlog.serialize;

import static com.anyilanxin.orcheng.eventlog.serialize.VarInt.int32Length;
import static com.anyilanxin.orcheng.eventlog.serialize.VarInt.int64Length;
import static com.anyilanxin.orcheng.eventlog.serialize.VarInt.uint32Length;
import static com.anyilanxin.orcheng.eventlog.serialize.VarInt.uint64Length;

import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import java.util.List;
import org.agrona.MutableDirectBuffer;

/**
 * 批帧编码（v1，小端 LEB128 varint，无对齐）。
 *
 * <p>一次追加调用 = 一个存储块 = 一个批帧。position 逐条不上 wire——由批级 {@code firstPosition + 下标} 推算；时间戳为批级（同批同时间戳）。
 *
 * <pre>
 * magic "EL"(0x45 0x4C) + version(1B) + flags(1B, bit0 预留 CRC) + batchLength(uvarint32)
 * ---- 以下计入 batchLength ----
 * firstPosition(uvarint64) + entryCount(uvarint32) + sourcePosition(svarint64) + timestamp(uvarint64)
 * entry[entryCount]:
 *   key(svarint64, -1=null) + entryFlags(1B bit0=skipProcessing) + sourceIndex(svarint32, -1=无)
 *   + metadataLen(uvarint32) + metadata + valueLen(uvarint32) + value
 * </pre>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BatchFrame {

  // wire 常量单一事实源（帧布局图见设计文档 §3.2/3.3 与本类 javadoc）
  public static final int MAGIC_1 = 0x45; // .E.
  public static final int MAGIC_2 = 0x4C; // .L.
  public static final int VERSION = 0x01;

  // 批级 flags: bit0 预留 CRC, 当前恒 0
  public static final int FLAG_RESERVED_CRC = 0x01;

  // 条目级 flags: bit0 = skipProcessing
  public static final int ENTRY_FLAG_SKIP_PROCESSING = 0x01;

  // 帧固定头（magic + version + flags）
  public static final int FIXED_HEADER_BYTES = 4;

  /**
   * 帧头最大字节数（固定头 4B + batchLength≤5B + firstPosition≤10B + entryCount≤5B + sourcePosition≤10B +
   * timestamp≤10B）：用于在定序锁外预留头部空间先序列化条目区，锁内仅回填帧头。
   */
  public static final int MAX_HEADER_BYTES = 44;

  private BatchFrame() {}

  /** 批帧总字节数（与 {@link #serialize} 写出严格一致） */
  public static int calculateLength(
      final long firstPosition,
      final long sourcePosition,
      final long timestamp,
      final List<AppendEntry> entries) {
    return frameLengthForBody(bodyLength(firstPosition, sourcePosition, timestamp, entries));
  }

  /** 根据已算出的 bodyLength 计算完整批帧字节数（避免临界区内重复遍历 entries） */
  public static int frameLengthForBody(final int bodyLength) {
    if (bodyLength < 0) {
      throw new IllegalArgumentException("bodyLength must be non-negative: " + bodyLength);
    }
    return Math.toIntExact((long) FIXED_HEADER_BYTES + uint32Length(bodyLength) + bodyLength);
  }

  /**
   * 按载荷字节数计算完整批帧的保守上界，供写入前容量预审。
   *
   * <p>上界包含固定头、body 长度、批级 position/count/source/timestamp，以及每条目的 key/flags/sourceIndex 与两个长度前缀； 所有
   * varint 均按最大 5（32 位）或 10（64 位）字节计。实际帧长只会小于或等于该值。
   */
  public static int maximumSerializedLength(final int entryCount, final int payloadBytes) {
    final long maximum = FIXED_HEADER_BYTES + 5L + 35L + 26L * entryCount + payloadBytes;
    return Math.toIntExact(maximum);
  }

  /** 编码整个批帧到目标 buffer；返回写出后的下一偏移。 */
  public static int serialize(
      final MutableDirectBuffer buffer,
      final int offset,
      final long firstPosition,
      final long sourcePosition,
      final long timestamp,
      final List<AppendEntry> entries) {
    final int bodyLength = bodyLength(firstPosition, sourcePosition, timestamp, entries);
    return serializeWithBodyLength(
        buffer, offset, bodyLength, firstPosition, sourcePosition, timestamp, entries);
  }

  /** 使用预计算的 {@code bodyLength} 编码批帧（避免定序临界区内重复遍历 entries） */
  public static int serializeWithBodyLength(
      final MutableDirectBuffer buffer,
      int offset,
      final int bodyLength,
      final long firstPosition,
      final long sourcePosition,
      final long timestamp,
      final List<AppendEntry> entries) {
    offset =
        writeHeader(
            buffer, offset, bodyLength, firstPosition, entries.size(), sourcePosition, timestamp);
    return serializeEntries(buffer, offset, entries);
  }

  /** 锁外预序列化单条目字节长度（避免 List.of 分配） */
  public static int entryLength(final AppendEntry entry) {
    if (entry == null) {
      throw new IllegalArgumentException("AppendEntry must not be null");
    }
    final int metadataLen = checkedLength(entry.metadata(), "metadata");
    final int valueLen = checkedLength(entry.value(), "value");
    final long len =
        (long) int64Length(entry.key())
            + 1
            + int32Length(entry.sourceIndex())
            + uint32Length(metadataLen)
            + metadataLen
            + uint32Length(valueLen)
            + valueLen;
    return checkedInt(len, "entryLength");
  }

  /** 锁外预序列化条目区字节长度（long 累加防溢出） */
  public static int entriesLength(final List<AppendEntry> entries) {
    long total = 0L;
    for (int i = 0, size = entries.size(); i < size; i++) {
      total += entryLength(entries.get(i));
      if (total > Integer.MAX_VALUE) {
        throw new IllegalArgumentException("BatchFrame entriesLength overflow: " + total);
      }
    }
    return (int) total;
  }

  /** 锁外预序列化单条目到 buffer，返回下一偏移 */
  public static int serializeEntry(
      final MutableDirectBuffer buffer, int offset, final AppendEntry entry) {
    offset = VarInt.writeInt64(buffer, offset, entry.key());
    buffer.putByte(offset++, (byte) (entry.isSkipProcessing() ? ENTRY_FLAG_SKIP_PROCESSING : 0));
    offset = VarInt.writeInt32(buffer, offset, entry.sourceIndex());
    offset = writeOpaque(buffer, offset, entry.metadata());
    return writeOpaque(buffer, offset, entry.value());
  }

  /** 锁外预序列化条目区到 buffer，返回下一偏移 */
  public static int serializeEntries(
      final MutableDirectBuffer buffer, int offset, final List<AppendEntry> entries) {
    for (int i = 0, size = entries.size(); i < size; i++) {
      offset = serializeEntry(buffer, offset, entries.get(i));
    }
    return offset;
  }

  /**
   * 锁内紧贴已序列化条目区前写入帧头（{@code entriesStartOffset} 须 ≥ {@link #MAX_HEADER_BYTES}）。
   *
   * @return 完整批帧在 buffer 中的起始偏移
   */
  public static int writeHeaderBeforeEntries(
      final MutableDirectBuffer buffer,
      final int entriesStartOffset,
      final int entriesLength,
      final long firstPosition,
      final int entryCount,
      final long sourcePosition,
      final long timestamp) {
    final int batchMetaLength =
        uint64Length(firstPosition)
            + uint32Length(entryCount)
            + int64Length(sourcePosition)
            + uint64Length(timestamp);
    final int bodyLength = checkedInt((long) batchMetaLength + entriesLength, "bodyLength");
    final int headerLength = FIXED_HEADER_BYTES + uint32Length(bodyLength) + batchMetaLength;
    final int headerStart = entriesStartOffset - headerLength;
    writeHeader(
        buffer, headerStart, bodyLength, firstPosition, entryCount, sourcePosition, timestamp);
    return headerStart;
  }

  /** 计算批帧头长度 + 已序列化条目区长度构成的完整帧长（不分配、不遍历） */
  public static int bodyLength(
      final long firstPosition,
      final long sourcePosition,
      final long timestamp,
      final List<AppendEntry> entries) {
    final long batchMeta =
        (long) uint64Length(firstPosition)
            + uint32Length(entries.size())
            + int64Length(sourcePosition)
            + uint64Length(timestamp);
    return checkedInt(batchMeta + entriesLength(entries), "bodyLength");
  }

  private static int writeHeader(
      final MutableDirectBuffer buffer,
      int offset,
      final int bodyLength,
      final long firstPosition,
      final int entryCount,
      final long sourcePosition,
      final long timestamp) {
    buffer.putByte(offset++, (byte) MAGIC_1);
    buffer.putByte(offset++, (byte) MAGIC_2);
    buffer.putByte(offset++, (byte) VERSION);
    buffer.putByte(offset++, (byte) 0); // flags 预留
    offset = VarInt.writeUInt32(buffer, offset, bodyLength);
    offset = VarInt.writeUInt64(buffer, offset, firstPosition);
    offset = VarInt.writeUInt32(buffer, offset, entryCount);
    offset = VarInt.writeInt64(buffer, offset, sourcePosition);
    return VarInt.writeUInt64(buffer, offset, timestamp);
  }

  /** 长度前缀 + 内容直写；null 视为空载荷（缓存 getLength，避免重复递归 StructPack 树） */
  private static int writeOpaque(
      final MutableDirectBuffer buffer, int offset, final BufferWriter payload) {
    if (payload == null) {
      buffer.putByte(offset++, (byte) 0);
      return offset;
    }
    final int length = checkedLength(payload, "payload");
    offset = VarInt.writeUInt32(buffer, offset, length);
    payload.write(buffer, offset);
    return offset + length;
  }

  private static int checkedLength(final BufferWriter writer, final String label) {
    if (writer == null) {
      return 0;
    }
    final int len = writer.getLength();
    if (len < 0) {
      throw new IllegalArgumentException(label + " length must be non-negative: " + len);
    }
    return len;
  }

  private static int checkedInt(final long value, final String label) {
    if (value < 0 || value > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("BatchFrame " + label + " overflow: " + value);
    }
    return (int) value;
  }
}
