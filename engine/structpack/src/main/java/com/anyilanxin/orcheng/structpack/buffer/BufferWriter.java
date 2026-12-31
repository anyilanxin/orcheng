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
package com.anyilanxin.orcheng.structpack.buffer;

import org.agrona.MutableDirectBuffer;

/**
 * 向 buffer 序列化的对象契约。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface BufferWriter {

  int getLength();

  void write(final MutableDirectBuffer buffer, final int offset);

  /**
   * 写入 buffer 并直接返回实际写入字节数（免去调用方额外调用 {@link #getLength()} 二次遍历字段）。
   *
   * <p>子类可覆写为单遍写出返回写入长度。
   */
  default int writeAndGetLength(final MutableDirectBuffer buffer, final int offset) {
    write(buffer, offset);
    return getLength();
  }
}
