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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.structpack.buffer.BufferGuard;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.structpack.property.ArrayProperty;
import com.anyilanxin.orcheng.structpack.property.BinaryProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.ObjectProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.value.LongValue;
import com.anyilanxin.orcheng.structpack.value.ObjectValue;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * structpack 所有权与透传能力测试：detach/copyTo/toSnapshotWriter 隔离、大载荷往返、validateFrame 与 Epoch 守卫。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@DisplayName("structpack 所有权与帧校验")
class StructPackOwnershipAndPassthroughTest {

  static class ChildRecord extends UnpackedObject {
    final LongProperty code = new LongProperty(1, "CODE", 0);
    final StringProperty label = new StringProperty(2, "LABEL", "");

    ChildRecord() {
      super(2);
      declareProperty(code).declareProperty(label);
    }
  }

  static class RichRecord extends UnpackedObject {
    final LongProperty id = new LongProperty(1, "ID", -1);
    final StringProperty name = new StringProperty(2, "NAME", "");
    final BinaryProperty payload = new BinaryProperty(3, "PAYLOAD", new UnsafeBuffer(new byte[0]));
    final ArrayProperty<LongValue> items = new ArrayProperty<>(4, "ITEMS", LongValue::new);
    final ObjectProperty<ChildRecord> child = new ObjectProperty<>(5, "CHILD", new ChildRecord());
    final LongProperty highId = new LongProperty(70, "HIGH_ID", 0);
    final StringProperty maxId = new StringProperty(127, "MAX_ID", "");

    RichRecord() {
      super(7);
      declareProperty(id)
          .declareProperty(name)
          .declareProperty(payload)
          .declareProperty(items)
          .declareProperty(child)
          .declareProperty(highId)
          .declareProperty(maxId);
    }
  }

  private static void poison(final UnsafeBuffer buffer) {
    for (int i = 0; i < buffer.capacity(); i++) {
      buffer.putByte(i, (byte) 0xAA);
    }
  }

  @Test
  @DisplayName("partial dirty write: 只改 1 个字段时未修改字段与高位字段完整保留")
  void partialDirtyWritePreservesUntouchedAndHighIdFields() {
    final RichRecord src = new RichRecord();
    src.id.setValue(10001L);
    src.name.setValue("process-alpha");
    src.payload.setValue(new byte[] {10, 20, 30, 40});
    src.items.add().setValue(111L);
    src.items.add().setValue(222L);
    src.child.getValue().code.setValue(42L);
    src.child.getValue().label.setValue("sub-node");
    src.highId.setValue(999999L);
    src.maxId.setValue("id-127-ok");

    final UnsafeBuffer wire1 = new UnsafeBuffer(new byte[1024]);
    final int len1 = src.writeAndGetLength(wire1, 0);
    assertThat(len1).isEqualTo(src.getLength());
    ObjectValue.validateFrame(wire1, 0, len1);

    // O(1) wrap 后仅改 id，不碰其余任何字段，再写回
    final RichRecord mid = new RichRecord();
    mid.wrap(wire1, 0, len1);
    mid.id.setValue(20002L);

    final UnsafeBuffer wire2 = new UnsafeBuffer(new byte[1024]);
    final int len2 = mid.writeAndGetLength(wire2, 0);
    assertThat(len2).isEqualTo(len1);
    ObjectValue.validateFrame(wire2, 0, len2);

    final RichRecord dst = new RichRecord();
    dst.wrap(wire2, 0, len2);
    assertThat(dst.id.getValue()).isEqualTo(20002L);
    assertThat(dst.name.getValueAsString()).isEqualTo("process-alpha");
    assertThat(dst.payload.getValueAsArray()).containsExactly(10, 20, 30, 40);
    assertThat(dst.items.size()).isEqualTo(2);
    assertThat(dst.items.get(0).getValue()).isEqualTo(111L);
    assertThat(dst.items.get(1).getValue()).isEqualTo(222L);
    assertThat(dst.child.getValue().code.getValue()).isEqualTo(42L);
    assertThat(dst.child.getValue().label.getValueAsString()).isEqualTo("sub-node");
    assertThat(dst.highId.getValue()).isEqualTo(999999L);
    assertThat(dst.maxId.getValueAsString()).isEqualTo("id-127-ok");
  }

  @Test
  @DisplayName("detach() 就地脱离外部复用 buffer: 源 buffer 被覆盖后全部字段完好")
  void detachSurvivesSourceBufferOverwrite() {
    final RichRecord src = new RichRecord();
    src.id.setValue(77L);
    src.name.setValue("keep-me-safe");
    src.payload.setValue(new byte[] {1, 2, 3});
    src.child.getValue().label.setValue("nested-safe");
    src.maxId.setValue("tail-safe");

    final UnsafeBuffer sharedArena = new UnsafeBuffer(new byte[512]);
    final int len = src.writeAndGetLength(sharedArena, 0);

    final RichRecord retained = new RichRecord();
    retained.wrap(sharedArena, 0, len);
    retained.detach();

    // 模拟上游复用并覆盖共享缓冲区
    poison(sharedArena);

    assertThat(retained.id.getValue()).isEqualTo(77L);
    assertThat(retained.name.getValueAsString()).isEqualTo("keep-me-safe");
    assertThat(retained.payload.getValueAsArray()).containsExactly(1, 2, 3);
    assertThat(retained.child.getValue().label.getValueAsString()).isEqualTo("nested-safe");
    assertThat(retained.maxId.getValueAsString()).isEqualTo("tail-safe");
  }

  @Test
  @DisplayName("copyTo() 零反序列化安全克隆: 源对象复用/源 buffer 覆写均不影响副本")
  void copyToIsolatesFromSourceReuseAndMutation() {
    final RichRecord src = new RichRecord();
    src.id.setValue(88L);
    src.name.setValue("original-name");
    src.child.getValue().code.setValue(9L);
    src.child.getValue().label.setValue("orig-child");

    final UnsafeBuffer sharedArena = new UnsafeBuffer(new byte[512]);
    final int len = src.writeAndGetLength(sharedArena, 0);

    final RichRecord cached = new RichRecord();
    cached.wrap(sharedArena, 0, len);

    final RichRecord cloned = cached.copyTo(new RichRecord());

    // 同时修改源对象并破坏源 buffer
    cached.id.setValue(999L);
    cached.name.setValue("mutated");
    cached.reset();
    poison(sharedArena);

    assertThat(cloned.id.getValue()).isEqualTo(88L);
    assertThat(cloned.name.getValueAsString()).isEqualTo("original-name");
    assertThat(cloned.child.getValue().code.getValue()).isEqualTo(9L);
    assertThat(cloned.child.getValue().label.getValueAsString()).isEqualTo("orig-child");
  }

  @Test
  @DisplayName("toSnapshotWriter() 克隆并序列化: 直接写出与源帧字节级一致且脱离源对象")
  void toSnapshotWriterProducesIndependentBytes() {
    final RichRecord src = new RichRecord();
    src.id.setValue(555L);
    src.name.setValue("event-payload");

    final DirectBufferWriter snapshot = src.toSnapshotWriter();
    // 修改并复位源对象，确认快照不受影响
    src.id.setValue(0L);
    src.reset();

    final UnsafeBuffer out = new UnsafeBuffer(new byte[snapshot.getLength()]);
    snapshot.write(out, 0);
    ObjectValue.validateFrame(out, 0, snapshot.getLength());

    final RichRecord decoded = new RichRecord();
    decoded.wrap(out, 0, snapshot.getLength());
    assertThat(decoded.id.getValue()).isEqualTo(555L);
    assertThat(decoded.name.getValueAsString()).isEqualTo("event-payload");
  }

  @Test
  @DisplayName("大帧 WIDE_OFFSET (>64KB 载荷) 读写往返与 validateFrame 校验")
  void wideOffsetLargePayloadRoundTrip() {
    final byte[] big = new byte[80_000];
    Arrays.fill(big, (byte) 0x5A);
    big[0] = 0x11;
    big[big.length - 1] = 0x77;

    final RichRecord src = new RichRecord();
    src.id.setValue(123456789L);
    src.payload.setValue(big);
    src.name.setValue("after-big");

    final byte[] frame = src.toSnapshotBytes();
    final UnsafeBuffer buf = new UnsafeBuffer(frame);
    ObjectValue.validateFrame(buf, 0, frame.length);

    final RichRecord dst = new RichRecord();
    dst.wrap(buf, 0, frame.length);
    assertThat(dst.id.getValue()).isEqualTo(123456789L);
    assertThat(dst.name.getValueAsString()).isEqualTo("after-big");
    final byte[] readBack = dst.payload.getValueAsArray();
    assertThat(readBack.length).isEqualTo(80_000);
    assertThat(readBack[0]).isEqualTo((byte) 0x11);
    assertThat(readBack[readBack.length - 1]).isEqualTo((byte) 0x77);
  }

  @Test
  @DisplayName("validateFrame 拒绝尾随脏字节与非法标志位")
  void validateFrameRejectsTrailingGarbageAndBadFlags() {
    final RichRecord src = new RichRecord();
    src.id.setValue(1L);
    final byte[] valid = src.toSnapshotBytes();

    final byte[] withTrailing = Arrays.copyOf(valid, valid.length + 1);
    assertThatThrownBy(() -> ObjectValue.validateFrame(new UnsafeBuffer(withTrailing), 0, withTrailing.length))
        .isInstanceOf(StructPackException.class)
        .hasMessageContaining("帧长与预期不一致");

    final byte[] badVersion = valid.clone();
    badVersion[2] = (byte) 0x09;
    assertThatThrownBy(() -> ObjectValue.validateFrame(new UnsafeBuffer(badVersion), 0, badVersion.length))
        .isInstanceOf(StructPackException.class)
        .hasMessageContaining("版本");
  }

  @Test
  @DisplayName("EpochTracker 守卫: 开启 guard 时跨轮次访问过期零拷贝视图立即抛异常, detach 后安全")
  void epochTrackerCatchesStaleAccessWhenEnabled() {
    final RichRecord src = new RichRecord();
    src.id.setValue(42L);
    src.name.setValue("guarded");
    final byte[] frame = src.toSnapshotBytes();
    final UnsafeBuffer buf = new UnsafeBuffer(frame);

    final BufferGuard.EpochTracker tracker = new BufferGuard.EpochTracker();
    final RichRecord view = new RichRecord();
    view.wrap(buf, 0, frame.length, tracker);

    final RichRecord detached = new RichRecord();
    detached.wrap(buf, 0, frame.length, tracker);
    detached.detach();

    tracker.invalidate();
    if (BufferGuard.ENABLED) {
      assertThatThrownBy(() -> view.toSnapshotBytes())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Stale zero-copy");
    }
    // detach 后的对象无论 guard 是否开启都安全可读
    assertThat(detached.id.getValue()).isEqualTo(42L);
    assertThat(detached.name.getValueAsString()).isEqualTo("guarded");
  }

  @Test
  @DisplayName("纯内存 copyTo() 不经序列化: 含未设必填字段与容器集合的对象可直接深拷贝并完全脱离源 buffer")
  void inMemoryCopyToWorksWithoutSerializationEvenWithRequiredFieldUnset() {
    final class UnwritablePartialRecord extends UnpackedObject {
      final LongProperty requiredId = new LongProperty(1, "REQ"); // 无默认值，序列化必抛异常
      final StringProperty name = new StringProperty(2, "NAME", "");
      final ArrayProperty<LongValue> nums = new ArrayProperty<>(3, "NUMS", LongValue::new);
      final ObjectProperty<ChildRecord> sub = new ObjectProperty<>(4, "SUB", new ChildRecord());

      UnwritablePartialRecord() {
        super(4);
        declareProperty(requiredId).declareProperty(name).declareProperty(nums).declareProperty(sub);
      }
    }

    final byte[] backing = "live-bytes".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    final UnsafeBuffer shared = new UnsafeBuffer(backing);

    final UnwritablePartialRecord src = new UnwritablePartialRecord();
    // 故意不设置 requiredId：若 copyTo 仍走序列化必然抛 StructPackException
    src.name.setValue(shared);
    src.nums.add().setValue(7L);
    src.nums.add().setValue(8L);
    src.sub.getValue().code.setValue(99L);
    src.sub.getValue().label.setValue(shared);

    final UnwritablePartialRecord dst = src.copyTo(new UnwritablePartialRecord());
    // 破坏源 buffer 与源对象，验证纯内存深拷贝完全隔离
    Arrays.fill(backing, (byte) 'X');
    src.reset();

    assertThat(dst.requiredId.isSet()).isFalse();
    assertThat(dst.name.getValueAsString()).isEqualTo("live-bytes");
    assertThat(dst.nums.size()).isEqualTo(2);
    assertThat(dst.nums.get(0).getValue()).isEqualTo(7L);
    assertThat(dst.nums.get(1).getValue()).isEqualTo(8L);
    assertThat(dst.sub.getValue().code.getValue()).isEqualTo(99L);
    assertThat(dst.sub.getValue().label.getValueAsString()).isEqualTo("live-bytes");
  }
}
