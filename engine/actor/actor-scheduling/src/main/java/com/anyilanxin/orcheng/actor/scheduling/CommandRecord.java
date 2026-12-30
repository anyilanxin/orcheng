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
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 批内单条命令记录：不可变 record 形态的 {@link AppendEntry}。
 *
 * <p>入批时 value 被物化为独立字节拷贝，后续对源缓冲的修改不再影响批内快照。快照以编码后的字节原样保留： 追加日志时直接拷贝，不再还原为 typed value
 * 后二次编码（省掉每条命令一次对象分配、一次 wrap 和一次全量编码）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public record CommandRecord(
    long key, int sourceIndex, BufferWriter header, BufferWriter valueSnapshot)
    implements AppendEntry {

  private static final byte[] EMPTY_BYTES = new byte[0];

  @Override
  public boolean isSkipProcessing() {
    return false;
  }

  @Override
  public BufferWriter metadata() {
    return header;
  }

  @Override
  public BufferWriter value() {
    return valueSnapshot;
  }

  /**
   * 将 {@code valueWriter} 的字节拷贝为独立快照。
   *
   * @param key 记录 key，无 key 传 {@code -1}
   * @param sourceIndex 批内回指，无回指传 {@code -1}
   * @param metadata 记录元数据
   * @param valueWriter 记录值
   * @return 批内命令记录
   */
  public static CommandRecord materialize(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter) {
    return materialize(key, sourceIndex, metadata, valueWriter, valueWriter.getLength());
  }

  /** 将 {@code valueWriter} 的字节拷贝为独立快照（调用方已算过长度时复用 {@code valueLength}）。 */
  static CommandRecord materialize(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter,
      final int valueLength) {
    final byte[] bytes = new byte[valueLength];
    valueWriter.write(new UnsafeBuffer(bytes), 0);
    return new CommandRecord(
        key, sourceIndex, metadata, new SliceBufferWriter(bytes, 0, valueLength));
  }

  /**
   * 将 {@code valueWriter} 写入给定不可变切片并复用调用方 {@code scratch} 包装器，省去每条记录的 {@code UnsafeBuffer} 与 {@code
   * DirectBufferWriter} 分配。
   */
  static CommandRecord materializeInto(
      final long key,
      final int sourceIndex,
      final BufferWriter metadata,
      final BufferWriter valueWriter,
      final int valueLength,
      final UnsafeBuffer scratch,
      final byte[] target,
      final int offset) {
    scratch.wrap(target, offset, valueLength);
    try {
      valueWriter.write(scratch, 0);
    } finally {
      scratch.wrap(EMPTY_BYTES);
    }
    return new CommandRecord(
        key, sourceIndex, metadata, new SliceBufferWriter(target, offset, valueLength));
  }

  /**
   * 轻量不可变字节切片写入器：直接 {@code putBytes} 写出，免 {@code UnsafeBuffer} + {@code DirectBufferWriter} 双重包装。
   */
  private static final class SliceBufferWriter implements BufferWriter {

    private final byte[] bytes;
    private final int offset;
    private final int length;

    SliceBufferWriter(final byte[] bytes, final int offset, final int length) {
      this.bytes = bytes;
      this.offset = offset;
      this.length = length;
    }

    @Override
    public int getLength() {
      return length;
    }

    @Override
    public void write(final MutableDirectBuffer buffer, final int writeOffset) {
      if (length > 0) {
        buffer.putBytes(writeOffset, bytes, offset, length);
      }
    }
  }
}
