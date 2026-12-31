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
package com.anyilanxin.orcheng.structpack.value;

import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 纯内存深拷贝 / {@code detach()} 用的单块紧凑字节区：
 * 整棵对象树内所有非空 {@code StringValue}/{@code BinaryValue}/{@code DocumentValue}/{@code PackedValue}
 * 共用一次连续 {@code byte[]} 分配，避免每个字符串单独 {@code new byte[]} 碎片分配，且 100% 脱离外部复用 buffer。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class CopySlab {
  private final byte[] bytes;
  private final UnsafeBuffer buffer;
  private int offset;

  public CopySlab(final int totalBytes) {
    this.bytes = new byte[totalBytes];
    this.buffer = new UnsafeBuffer(this.bytes);
  }

  /** 将 {@code src[0..length)} 拷入连续私有区并返回起始偏移。 */
  public int copy(final DirectBuffer src, final int length) {
    final int start = offset;
    src.getBytes(0, bytes, start, length);
    offset = start + length;
    return start;
  }

  public UnsafeBuffer buffer() {
    return buffer;
  }
}
