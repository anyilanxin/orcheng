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

import com.anyilanxin.orcheng.structpack.PackerReader;
import com.anyilanxin.orcheng.structpack.PackerWriter;

/**
 * 值载体基类：只管数据与 structpack 编解码，不管 key/默认值/isSet（那是 {@code BaseProperty} 的职责）。
 *
 * <p>所有实现遵循：预分配复用（{@link #reset()} 后可重读）、读路径零分配（字符串/二进制为零拷贝视图）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public abstract class BaseValue {

  public abstract void reset();

  public abstract void read(final PackerReader reader);

  public abstract void write(final PackerWriter writer);

  public abstract int getEncodedLength();

  /** 纯内存深拷贝 / detach 所需的变长字节数（标量恒为 0）。 */
  public int copiedBytesSize() {
    return 0;
  }

  /** 纯内存深拷贝（不经过任何序列化/反序列化）：标量直接值赋值，变长字节视图拷入私有 {@link CopySlab}。 */
  public abstract void copyFrom(final BaseValue source, final CopySlab slab);

  /** 就地脱离外部复用 buffer：标量无操作，变长字节视图重绑至私有 {@link CopySlab}。 */
  public void detachInto(final CopySlab slab) {
    // 标量值本身无外部 buffer 引用，默认无操作
  }

  public abstract void writeJSON(final StringBuilder builder);

  /** 调试/导出用字符串形式（复用 writeJSON，非热路径） */
  @Override
  public String toString() {
    final StringBuilder builder = new StringBuilder();
    writeJSON(builder);
    return builder.toString();
  }
}
