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
package com.anyilanxin.orcheng.structpack;

import com.anyilanxin.orcheng.structpack.buffer.BufferGuard;
import com.anyilanxin.orcheng.structpack.buffer.BufferReader;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.structpack.value.ObjectValue;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

/**
 * Record/Entity 基类入口（与 msgpack 模块的 {@code UnpackedObject} 同名同责）。
 *
 * <pre>{@code
 * MyRecord r = new MyRecord();
 * r.wrap(directBuffer);                    // 零拷贝反序列化
 * int len = r.writeAndGetLength(buf, 0);   // 单遍写出并返回长度
 * r.detach();                              // 就地脱离外部复用 buffer，安全保留当前状态
 * r.copyTo(new MyRecord());                // 安全深度克隆到新对象（单块私有 byte[] 隔离）
 * DirectBufferWriter snap = r.toSnapshotWriter(); // 直接克隆并序列化为字节快照
 * r.reset();                               // 复用复位
 * }</pre>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class UnpackedObject extends ObjectValue implements BufferReader, BufferWriter {

  protected final PackerReader reader = new PackerReader();
  protected final PackerWriter writer = new PackerWriter();

  public UnpackedObject(final int initialCapacity) {
    super(initialCapacity);
  }

  public UnpackedObject() {}

  public void wrap(final DirectBuffer buff) {
    wrap(buff, 0, buff.capacity());
  }

  @Override
  public void wrap(final DirectBuffer buff, final int offset, final int length) {
    wrap(buff, offset, length, null);
  }

  /** 带复用缓冲区代数守卫的零拷贝绑定：开启 {@code -Dorcheng.structpack.guard=true} 时拦截跨轮次误用。 */
  public void wrap(
      final DirectBuffer buff,
      final int offset,
      final int length,
      final BufferGuard.EpochTracker epochTracker) {
    reader.wrap(buff, offset, length);
    try {
      read(reader);
      bindEpochTracker(epochTracker);
    } catch (final StructPackException e) {
      throw e;
    } catch (final Exception e) {
      throw new StructPackException(
          "对象反序列化失败。反序列化停留在偏移量 " + reader.getOffset() + "，总长度 " + length, e);
    }
  }

  @Override
  public int getLength() {
    return getEncodedLength();
  }

  @Override
  public void write(final MutableDirectBuffer buffer, final int offset) {
    writer.wrap(buffer, offset);
    write(writer);
  }

  /** 单遍写出并返回实际写入字节数，消除 {@code write() + getLength()} 二次字段遍历。 */
  @Override
  public int writeAndGetLength(final MutableDirectBuffer buffer, final int offset) {
    writer.wrap(buffer, offset);
    write(writer);
    return writer.getOffset() - offset;
  }

  @Override
  public UnpackedObject detach() {
    super.detach();
    return this;
  }

  /** 绑定一块完全私有的 structpack 字节快照（无外部 buffer 共享，适用于跨类型容器物化与安全拷贝）。 */
  public void wrapOwned(final byte[] ownedBytes) {
    wrapOwnedBytes(ownedBytes);
  }

  /**
   * 纯内存安全深度克隆到同类型目标对象（零序列化/零反序列化，100% 脱离源 buffer）。
   *
   * <p>标量字段直接值拷贝，变长字节视图合并进单块紧凑私有 {@code CopySlab}，彻底消除浅引用串数据隐患。
   */
  public <T extends UnpackedObject> T copyTo(final T target) {
    if (target == null) {
      throw new IllegalArgumentException("copyTo 目标对象不可为 null");
    }
    if (!getClass().equals(target.getClass())) {
      throw new IllegalArgumentException(
          "类型不一致，无法克隆: " + getClass().getName() + " -> " + target.getClass().getName());
    }
    target.copyFrom(this, null);
    return target;
  }
}
