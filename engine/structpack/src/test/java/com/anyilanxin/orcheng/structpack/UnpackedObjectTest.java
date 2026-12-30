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

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.ObjectProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * UnpackedObject 与深层嵌套 ObjectProperty 测试。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@DisplayName("UnpackedObject/嵌套对象")
class UnpackedObjectTest {


  static class Inner extends UnpackedObject {
    final LongProperty v = new LongProperty(1, "V", 0);

    Inner() {
      super(1);
      declareProperty(v);
    }
  }

  static class Middle extends UnpackedObject {
    final ObjectProperty<Inner> inner = new ObjectProperty<>(1, "IN", new Inner());
    final StringProperty tag = new StringProperty(2, "TAG", "-");

    Middle() {
      super(2);
      declareProperty(inner);
      declareProperty(tag);
    }
  }

  static class Outer extends UnpackedObject {
    final ObjectProperty<Middle> middle = new ObjectProperty<>(1, "MID", new Middle());
    final LongProperty top = new LongProperty(2, "TOP", 0);

    Outer() {
      super(2);
      declareProperty(middle);
      declareProperty(top);
    }
  }

  @Test
  @DisplayName("三层嵌套帧内帧往返")
  void deepNestingRoundTrip() {
    final Outer source = new Outer();
    source.middle.getValue().inner.getValue().v.setValue(99);
    source.middle.getValue().tag.setValue("中层");
    source.top.setValue(Long.MAX_VALUE);

    final UnsafeBuffer buffer = new UnsafeBuffer(new byte[256]);
    source.write(buffer, 0);
    final int length = source.getLength();
    assertThat(length).isPositive();

    final Outer target = new Outer();
    target.wrap(buffer, 0, length);
    assertThat(target.middle.getValue().inner.getValue().v.getValue()).isEqualTo(99);
    assertThat(target.middle.getValue().tag.getValueAsString()).isEqualTo("中层");
    assertThat(target.top.getValue()).isEqualTo(Long.MAX_VALUE);

    // 嵌套子帧也是独立合法帧: 直接把 middle 子对象写出的字节单独读回
    final UnsafeBuffer childBuffer = new UnsafeBuffer(new byte[128]);
    final Middle child = target.middle.getValue();
    child.write(childBuffer, 0);
    final Middle childTarget = new Middle();
    childTarget.wrap(childBuffer, 0, child.getLength());
    assertThat(childTarget.inner.getValue().v.getValue()).isEqualTo(99);
  }

  @Test
  @DisplayName("同一 Record 实例多次 wrap 复用")
  void repeatedWrap() {
    final Inner inner = new Inner();
    final Inner reader = new Inner();
    final UnsafeBuffer buffer = new UnsafeBuffer(new byte[64]);
    for (long round = 1; round <= 5; round++) {
      inner.reset();
      inner.v.setValue(round * 10);
      inner.write(buffer, 0);
      // 复用同一个 reader 实例，且不显式调用 reset()，验证 read() 入口自动清空旧状态
      reader.wrap(buffer, 0, inner.getLength());
      assertThat(reader.v.getValue()).isEqualTo(round * 10);
    }
  }

  static class V1Record extends UnpackedObject {
    final LongProperty id = new LongProperty(1, "ID", -1);

    V1Record() {
      super(1);
      declareProperty(id);
    }
  }

  static class V2Record extends UnpackedObject {
    final LongProperty id = new LongProperty(1, "ID", -1);
    final LongProperty extra = new LongProperty(2, "EXTRA", 60);

    V2Record() {
      super(2);
      declareProperty(id);
      declareProperty(extra);
    }
  }

  static class BareContainer extends UnpackedObject {
    BareContainer() {
      super(0);
    }
  }

  @Test
  @DisplayName("复用读取 v2->v1 缺席字段恢复默认值，不残留旧值")
  void reuseResetsMissingOptionalFieldToDefault() {
    final V2Record v2 = new V2Record();
    v2.id.setValue(1);
    v2.extra.setValue(999);
    final byte[] v2Bytes = BufferUtil.toBytes(v2);

    final V1Record v1 = new V1Record();
    v1.id.setValue(2);
    final byte[] v1Bytes = BufferUtil.toBytes(v1);

    final V2Record reader = new V2Record();
    reader.wrap(new UnsafeBuffer(v2Bytes));
    assertThat(reader.extra.getValue()).isEqualTo(999);

    reader.wrap(new UnsafeBuffer(v1Bytes));
    assertThat(reader.id.getValue()).isEqualTo(2);
    assertThat(reader.extra.getValue()).isEqualTo(60);
    assertThat(reader.extra.isSet()).isFalse();
  }

  @Test
  @DisplayName("复用读取多轮含未声明字段的帧不累积 undeclaredCount")
  void reuseDoesNotAccumulateUndeclaredProperties() {
    final V1Record writer = new V1Record();
    writer.id.setValue(1);
    final byte[] v1Bytes = BufferUtil.toBytes(writer);
    // 在 v1 帧尾部手动拼接 1 个未声明字段（替换尾部的 undeclaredCount=0）
    final byte[] keyBytes = "U".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    final byte[] withUndeclared = new byte[v1Bytes.length + 1 + keyBytes.length + 1];
    System.arraycopy(v1Bytes, 0, withUndeclared, 0, v1Bytes.length - 1);
    int pos = v1Bytes.length - 1;
    withUndeclared[pos++] = 1; // undeclaredCount = 1
    withUndeclared[pos++] = (byte) keyBytes.length;
    System.arraycopy(keyBytes, 0, withUndeclared, pos, keyBytes.length);
    pos += keyBytes.length;
    withUndeclared[pos] = (byte) PackerReader.TAG_NIL; // nil value

    final V1Record reader = new V1Record();
    reader.wrap(new UnsafeBuffer(withUndeclared));
    assertThat(reader.undeclaredCount()).isEqualTo(1);

    reader.wrap(new UnsafeBuffer(withUndeclared));
    assertThat(reader.undeclaredCount()).isEqualTo(1);

    reader.wrap(new UnsafeBuffer(v1Bytes));
    assertThat(reader.undeclaredCount()).isZero();
  }

  @Test
  @DisplayName("纯容器复用读取非空帧->空帧及 copyInto 覆盖后恢复为空")
  void passthroughContainerReuseClearsOldFrame() {
    final Inner nonEmpty = new Inner();
    nonEmpty.v.setValue(42);
    final BareContainer empty = new BareContainer();
    final byte[] nonEmptyBytes = BufferUtil.toBytes(nonEmpty);
    final byte[] emptyBytes = BufferUtil.toBytes(empty);

    final BareContainer container = new BareContainer();
    container.wrap(new UnsafeBuffer(nonEmptyBytes));
    assertThat(container.isEmpty()).isFalse();

    container.wrap(new UnsafeBuffer(emptyBytes));
    assertThat(container.isEmpty()).isTrue();
    assertThat(BufferUtil.toBytes(container)).isEqualTo(emptyBytes);

    final ObjectProperty<BareContainer> prop = new ObjectProperty<>(1, "NESTED", new BareContainer());
    BufferUtil.copyInto(nonEmpty, prop);
    assertThat(prop.getValue().isEmpty()).isFalse();
    BufferUtil.copyInto(empty, prop);
    assertThat(prop.getValue().isEmpty()).isTrue();
    assertThat(BufferUtil.toBytes(prop.getValue())).isEqualTo(emptyBytes);
  }

  @Test
  @DisplayName("wrap 后 getLength 与实际写出长度一致")
  void lengthConsistency() {
    final Middle middle = new Middle();
    middle.tag.setValue("tag");
    middle.inner.getValue().v.setValue(7);
    final UnsafeBuffer buffer = new UnsafeBuffer(new byte[128]);
    middle.write(buffer, 0);
    final Middle target = new Middle();
    target.wrap(buffer, 0, middle.getLength());
    final UnsafeBuffer out = new UnsafeBuffer(new byte[128]);
    target.write(out, 0);
    assertThat(out.getByte(target.getLength())).isZero(); // 未越界写出
  }
}
