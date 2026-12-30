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
package com.anyilanxin.orcheng.eventlog.impl.flow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.FlowControlParams;
import com.anyilanxin.orcheng.eventlog.InMemoryEventStore;
import com.anyilanxin.orcheng.eventlog.TestEntries;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.eventlog.impl.EventLogImpl;
import com.anyilanxin.orcheng.eventlog.impl.EventLogMetrics;
import com.anyilanxin.orcheng.eventlog.impl.reader.EventLogReaderImpl;
import com.anyilanxin.orcheng.eventlog.impl.sequencer.PositionSequencer;
import com.anyilanxin.orcheng.eventlog.serialize.BatchFrame;
import com.anyilanxin.orcheng.eventlog.serialize.BatchFrameDecoder;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("EventLog 加固回归测试")
class EventLogHardeningRegressionTest {

  @Test
  @DisplayName("P0-E1: 穿插 >2000 条内部位置与 >1024 活跃批时 FIFO 环自动扩容且零泄漏")
  void inflightRingInterleavedPositionsAndGrowthLeakNothing() {
    final var controller =
        new FlowController(
            new FlowControlParams(2048, 1, 2048, 0.1, 1_000_000),
            System::nanoTime,
            EventLogMetrics.noop());
    long pos = 1;
    for (int i = 0; i < 1200; i++) {
      assertThat(controller.tryAcquire(WriteContext.USER_COMMAND)).isNull();
      assertThat(controller.tryReserveBytes(100)).isTrue();
      controller.onAppend(pos, pos, 1, true, 100);
      pos += 3; // 模拟中间穿插非 USER_COMMAND 记录
    }
    assertThat(controller.windowInflight()).isEqualTo(1200);
    controller.onProcessed(pos);
    assertThat(controller.windowInflight()).isZero();
    assertThat(controller.canAcquire(WriteContext.USER_COMMAND, 1_000_000)).isTrue();
  }

  @Test
  @DisplayName("P1-E1: FlowControlParams.disabled() 真正关闭 AIMD，不塌缩至 1")
  void disabledParamsDoNotCollapseWindow() {
    final var params = FlowControlParams.disabled();
    assertThat(params.aimdEnabled()).isFalse();
    final var nano = new AtomicLong(1_000L);
    final var controller = new FlowController(params, nano::get, EventLogMetrics.noop());
    for (int i = 1; i <= 500; i++) {
      assertThat(controller.tryAcquire(WriteContext.USER_COMMAND)).isNull();
      controller.onAppend(i, i, 1, false, 0);
      nano.addAndGet(i % 2 == 0 ? 100 : 100_000);
      controller.onProcessed(i);
    }
    assertThat(controller.tryAcquire(WriteContext.USER_COMMAND)).isNull();
    assertThat(controller.tryAcquire(WriteContext.USER_COMMAND)).isNull();
  }

  @Test
  @DisplayName("P1-E2: seekToFirstEntry 重置 getPosition() 为 0")
  void seekToFirstEntryResetsLastPosition() {
    final var store = new InMemoryEventStore();
    try (final var log =
        new EventLogImpl(
            store, "test-log", 1, 4096, Clock.systemUTC(), FlowControlParams.disabled(), null)) {
      log.newWriter().tryAppend(WriteContext.INTERNAL, TestEntries.simple());
      log.newWriter().tryAppend(WriteContext.INTERNAL, TestEntries.simple());
      try (final var reader = log.newReader()) {
        assertThat(reader.next().getPosition()).isEqualTo(1);
        assertThat(reader.getPosition()).isEqualTo(1);
        reader.seekToFirstEntry();
        assertThat(reader.getPosition()).isZero();
        assertThat(reader.next().getPosition()).isEqualTo(1);
      }
    } finally {
      store.shutdown();
    }
  }

  @Test
  @DisplayName("P1-E4: EventLogImpl.close() 注销 Gauge，重建同名实例指标继续更新")
  void eventLogMetricsUnregistersGaugesOnClose() {
    final var registry = new SimpleMeterRegistry();
    final var store = new InMemoryEventStore();
    final var log1 =
        new EventLogImpl(
            store, "shared-log", 1, 4096, Clock.systemUTC(), FlowControlParams.defaults(), registry);
    log1.close();
    assertThat(registry.find("eventlog.position.committed").tag("log", "shared-log").gauge())
        .isNull();

    final var log2 =
        new EventLogImpl(
            store, "shared-log", 1, 4096, Clock.systemUTC(), FlowControlParams.defaults(), registry);
    try {
      log2.newWriter().tryAppend(WriteContext.USER_COMMAND, TestEntries.simple());
      assertThat(
              registry
                  .find("eventlog.position.committed")
                  .tag("log", "shared-log")
                  .gauge()
                  .value())
          .isEqualTo(1.0);
    } finally {
      log2.close();
      store.shutdown();
    }
  }

  @Test
  @DisplayName("P1-E5: 负长度/异常载荷预序列化失败时归还窗口占位")
  void preSerializationFailureReleasesAdmission() {
    final var store = new InMemoryEventStore();
    final var controller =
        new FlowController(
            new FlowControlParams(1, 1, 1, 0.1, 1024), System::nanoTime, EventLogMetrics.noop());
    final var sequencer =
        new PositionSequencer(store, controller, EventLogMetrics.noop(), 4096, 1, Clock.systemUTC());
    try {
      final BufferWriter badWriter =
          new BufferWriter() {
            @Override
            public int getLength() {
              return -5;
            }

            @Override
            public void write(final MutableDirectBuffer buffer, final int offset) {}
          };
      final var badEntry = AppendEntry.of(1L, null, badWriter, -1);
      final var res = sequencer.tryAppend(WriteContext.USER_COMMAND, List.of(badEntry));
      assertThat(res).isInstanceOf(AppendResult.Rejected.class);
      assertThat(controller.windowInflight()).isZero();
      assertThat(controller.canAcquire(WriteContext.USER_COMMAND, 1024)).isTrue();
    } finally {
      sequencer.close();
      store.shutdown();
    }
  }

  @Test
  @DisplayName("P2-E1: Follower 经 onCommit 同步 store.getLastCommittedPosition() 推进 awaitCommit")
  void followerAdvancesCommittedPositionOnStoreCommit() {
    final var store = new InMemoryEventStore();
    final var leaderLog =
        new EventLogImpl(
            store, "leader", 1, 4096, Clock.systemUTC(), FlowControlParams.disabled(), null);
    final var followerLog =
        new EventLogImpl(
            store, "follower", 1, 4096, Clock.systemUTC(), FlowControlParams.disabled(), null);
    try {
      final var committed = new AtomicBoolean(false);
      followerLog.awaitCommit(1L, () -> committed.set(true));
      leaderLog.newWriter().tryAppend(WriteContext.INTERNAL, TestEntries.simple());
      assertThat(followerLog.getLastCommittedPosition()).isEqualTo(1L);
      assertThat(committed.get()).isTrue();
    } finally {
      followerLog.close();
      leaderLog.close();
      store.shutdown();
    }
  }

  @Test
  @DisplayName("P2-E2: BatchFrameDecoder 拒绝有符号溢出负 bodyLength")
  void batchFrameDecoderRejectsNegativeLength() {
    final var buf = new ExpandableArrayBuffer(16);
    buf.putByte(0, (byte) BatchFrame.MAGIC_1);
    buf.putByte(1, (byte) BatchFrame.MAGIC_2);
    buf.putByte(2, (byte) BatchFrame.VERSION);
    buf.putByte(3, (byte) 0);
    // 0x80000000 encoded as uvarint32 = negative signed int
    buf.putByte(4, (byte) 0x80);
    buf.putByte(5, (byte) 0x80);
    buf.putByte(6, (byte) 0x80);
    buf.putByte(7, (byte) 0x80);
    buf.putByte(8, (byte) 0x08);
    final DirectBuffer view = buf;
    final var decoder = new BatchFrameDecoder();
    assertThatThrownBy(() -> decoder.wrap(view)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("P2-E3: OrderedCommitGate.Waiter.cancel() 重复取消与关闭后取消返回 false")
  void commitGateWaiterCancelIsIdempotent() {
    final var gate = new OrderedCommitGate(new AtomicLong(0));
    final var w1 = gate.await(10, () -> {});
    assertThat(w1.cancel()).isTrue();
    assertThat(w1.cancel()).isFalse();

    final var w2 = gate.await(20, () -> {});
    gate.close();
    assertThat(w2.cancel()).isFalse();
  }
}
