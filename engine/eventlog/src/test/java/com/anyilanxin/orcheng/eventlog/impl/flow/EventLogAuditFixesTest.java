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

import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.FlowControlParams;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.eventlog.InMemoryEventStore;
import com.anyilanxin.orcheng.eventlog.impl.EventLogMetrics;
import com.anyilanxin.orcheng.eventlog.impl.sequencer.PositionSequencer;
import com.anyilanxin.orcheng.eventlog.serialize.BatchFrame;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("EventLog 审查修复回归测试")
class EventLogAuditFixesTest {

  @Test
  @DisplayName("EL-P0-1: onFailure 仅精确释放失败单批，不误释放更早正常在途批")
  void onFailureReleasesOnlyExactBatch() {
    final var controller =
        new FlowController(
            new FlowControlParams(10, 1, 10, 0.1, 0), System::nanoTime, EventLogMetrics.noop());
    for (final long pos : new long[] {1, 2, 5}) {
      assertThat(controller.tryAcquire(WriteContext.USER_COMMAND)).isNull();
      controller.onAppend(pos, pos, 1, true, 0);
    }
    assertThat(controller.windowInflight()).isEqualTo(3);

    controller.onFailure(5, new RuntimeException("boom"));
    assertThat(controller.windowInflight()).isEqualTo(2);

    // 更早的 1、2 仍处于在途状态，重复对 5 失败不重复归还
    controller.onFailure(5, new RuntimeException("duplicate"));
    assertThat(controller.windowInflight()).isEqualTo(2);

    controller.onProcessed(2);
    assertThat(controller.windowInflight()).isZero();
  }

  @Test
  @DisplayName("EL-P0-1: InflightRing 单调 FIFO 环在非用户事件跨 1024 槽距时零泄漏、零误驱逐")
  void inflightRingHandlesPositionSpanBeyond1024WithoutLeak() {
    final var ring = new InflightRing();
    ring.add(10L, 100L, 64, 1);
    ring.add(1200L, 200L, 128, 2);

    assertThat(ring.isActive(10L)).isTrue();
    assertThat(ring.isActive(1200L)).isTrue();
    assertThat(ring.oldestPosition()).isEqualTo(10L);

    assertThat(ring.popUpTo(10L)).isTrue();
    assertThat(ring.lastPoppedFrameBytes()).isEqualTo(64);
    assertThat(ring.lastPoppedEntryCount()).isEqualTo(1);
    assertThat(ring.isActive(10L)).isFalse();
    assertThat(ring.isActive(1200L)).isTrue();
    assertThat(ring.oldestPosition()).isEqualTo(1200L);

    assertThat(ring.releaseExact(1200L)).isTrue();
    assertThat(ring.lastPoppedFrameBytes()).isEqualTo(128);
    assertThat(ring.lastPoppedEntryCount()).isEqualTo(2);
    assertThat(ring.isEmpty()).isTrue();
  }

  @Test
  @DisplayName("EL-P0-1: 并发 onAppend / onFailure / onProcessed 不发生负漂移")
  void concurrentReleaseAndFailureDoNotDriftNegative() throws Exception {
    final var controller =
        new FlowController(
            new FlowControlParams(512, 1, 512, 0.1, 0), System::nanoTime, EventLogMetrics.noop());
    final int total = 2_000;
    final var pool = Executors.newFixedThreadPool(3);
    try {
      final var done = new CountDownLatch(total);
      for (int i = 1; i <= total; i++) {
        final long pos = i;
        while (controller.tryAcquire(WriteContext.USER_COMMAND) != null) {
          Thread.onSpinWait();
        }
        controller.onAppend(pos, pos, 1, true, 0);
        pool.execute(
            () -> {
              controller.onFailure(pos, new RuntimeException("race"));
              done.countDown();
            });
        pool.execute(() -> controller.onProcessed(pos));
      }
      assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
      pool.shutdown();
      assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      controller.releaseAll();
      assertThat(controller.windowInflight()).isZero();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  @DisplayName("EL-P0-2: OrderedCommitGate 单回调异常不中断后续等待者")
  void commitGateIsolatesCallbackExceptions() {
    final var watermark = new AtomicLong(0);
    final var gate = new OrderedCommitGate(watermark);
    final var executed = new AtomicInteger();

    gate.await(
        10,
        () -> {
          throw new RuntimeException("callback boom");
        });
    gate.await(10, executed::incrementAndGet);
    gate.await(20, executed::incrementAndGet);

    watermark.set(20);
    gate.advance(20);
    assertThat(executed.get()).isEqualTo(2);
  }

  @Test
  @DisplayName("EL-P1-3: RttEstimator 周期滚动 minRtt，早期异常极小样本不永久锁死")
  void rttEstimatorRollsMinRttAcrossWindow() {
    final var estimator = new RttEstimator();
    estimator.sample(1L); // 极小异常样本
    assertThat(estimator.minRttNanos()).isEqualTo(1L);

    for (int i = 0; i < 20_000; i++) {
      estimator.sample(100L);
    }
    assertThat(estimator.minRttNanos()).isEqualTo(100L);
    assertThat(estimator.gradient()).isBetween(0.99, 1.01);
  }

  @Test
  @DisplayName("EL-P1-3: AimdWindow max=1 时仍生效")
  void aimdWindowMaxOneRemainsEnabled() {
    final var params = new FlowControlParams(1, 1, 1, 0.1, 0);
    assertThat(params.aimdEnabled()).isTrue();
    final var window = new AimdWindow(1, 1, 1, 0.1);
    assertThat(window.enabled()).isTrue();
    assertThat(window.tryAcquire()).isTrue();
    assertThat(window.tryAcquire()).isFalse();
    window.release();
    assertThat(window.tryAcquire()).isTrue();
  }

  @Test
  @DisplayName("EL-P1-4 / EL-Perf-1: BatchFrame 支持 null metadata 且预计算 bodyLength 与写出一致")
  void batchFrameHandlesNullMetadataAndPrecomputedBodyLength() {
    final BufferWriter payload = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[] {1, 2}));
    final AppendEntry entry =
        new AppendEntry() {
          @Override
          public long key() {
            return 7L;
          }

          @Override
          public BufferWriter metadata() {
            return null;
          }

          @Override
          public BufferWriter value() {
            return payload;
          }

          @Override
          public int sourceIndex() {
            return -1;
          }

          @Override
          public boolean isSkipProcessing() {
            return false;
          }
        };
    final List<AppendEntry> entries = List.of(entry);
    final int bodyLength = BatchFrame.bodyLength(1L, -1L, 1234L, entries);
    final int expectedFrame = BatchFrame.frameLengthForBody(bodyLength);
    assertThat(BatchFrame.calculateLength(1L, -1L, 1234L, entries)).isEqualTo(expectedFrame);

    final var buf = new ExpandableArrayBuffer(expectedFrame);
    final int written =
        BatchFrame.serializeWithBodyLength(buf, 0, bodyLength, 1L, -1L, 1234L, entries);
    assertThat(written).isEqualTo(expectedFrame);
  }

  @Test
  @DisplayName("EL-P1-1: PositionSequencer frozen 时 canAppend 仅放行 PROCESSING_RESULT 与 INTERNAL")
  void positionSequencerCanAppendRespectsFrozen() {
    final var store = new InMemoryEventStore();
    final var controller =
        new FlowController(FlowControlParams.disabled(), System::nanoTime, EventLogMetrics.noop());
    final var sequencer =
        new PositionSequencer(store, controller, EventLogMetrics.noop(), 4096, 1, Clock.systemUTC());
    try {
      sequencer.freeze();
      assertThat(sequencer.canAppend(WriteContext.USER_COMMAND, 1, 64)).isFalse();
      assertThat(sequencer.canAppend(WriteContext.SCHEDULED, 1, 64)).isFalse();
      assertThat(sequencer.canAppend(WriteContext.PROCESSING_RESULT, 1, 64)).isTrue();
      assertThat(sequencer.canAppend(WriteContext.INTERNAL, 1, 64)).isTrue();
    } finally {
      sequencer.close();
      store.shutdown();
    }
  }

  @Test
  @DisplayName("EL-P1-2: seekToNextEntry 目标位于 gap 或已裁剪且不存在时返回 false 并清空游标")
  void seekToNextEntryMissingPositionResetsCursor() {
    final var store = new InMemoryEventStore();
    final var controller =
        new FlowController(FlowControlParams.disabled(), System::nanoTime, EventLogMetrics.noop());
    final var sequencer =
        new PositionSequencer(store, controller, EventLogMetrics.noop(), 4096, 10, Clock.systemUTC());
    try {
      final BufferWriter payload = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[] {1}));
      final AppendEntry entry =
          new AppendEntry() {
            @Override
            public long key() {
              return 1L;
            }

            @Override
            public BufferWriter metadata() {
              return payload;
            }

            @Override
            public BufferWriter value() {
              return payload;
            }

            @Override
            public int sourceIndex() {
              return -1;
            }

            @Override
            public boolean isSkipProcessing() {
              return false;
            }
          };
      // 仅写入 position 10，position 5 不存在：返回 false 且回退底层游标不丢弃块 10
      sequencer.tryAppend(WriteContext.INTERNAL, List.of(entry));
      final var reader =
          new com.anyilanxin.orcheng.eventlog.impl.reader.EventLogReaderImpl(store.newReader());
      try {
        assertThat(reader.seekToNextEntry(5L)).isFalse();
        assertThat(reader.hasNext()).isTrue();
        assertThat(reader.next().getPosition()).isEqualTo(10L);
      } finally {
        reader.close();
      }
    } finally {
      sequencer.close();
      store.shutdown();
    }
  }
}
