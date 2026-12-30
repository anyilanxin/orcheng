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
package com.anyilanxin.orcheng.eventlog;

import com.anyilanxin.orcheng.eventlog.impl.EventLogMetrics;
import com.anyilanxin.orcheng.eventlog.impl.flow.FlowController;
import com.anyilanxin.orcheng.eventlog.impl.sequencer.PositionSequencer;
import com.anyilanxin.orcheng.eventlog.storage.EventStore;
import com.anyilanxin.orcheng.eventlog.storage.EventStoreReader;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * EventLog 性能基线复测入口（独立 main，对齐 eventlog-design/02-eventlog-performance-estimate.md 场景）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class EventLogPerfBenchmark {

  private EventLogPerfBenchmark() {}

  public static void main(final String[] args) throws Exception {
    System.out.printf(
        Locale.ROOT,
        "ENV: JDK=%s | OS=%s %s | CPUs=%d%n",
        System.getProperty("java.version"),
        System.getProperty("os.name"),
        System.getProperty("os.arch"),
        Runtime.getRuntime().availableProcessors());
    System.out.println("=== EventLog Performance Benchmark (post fix/raft-eventlog-all) ===");

    final BufferWriter meta = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[16]));
    final BufferWriter value = new DirectBufferWriter().wrap(new UnsafeBuffer(new byte[48]));
    final AppendEntry oneEntry = entry(42L, meta, value);
    final List<AppendEntry> oneBatch = List.of(oneEntry);
    final List<AppendEntry> tenBatch = new ArrayList<>(10);
    for (int i = 0; i < 10; i++) {
      tenBatch.add(entry(i + 1L, meta, value));
    }

    benchInternal("EL1_INTERNAL_1perBatch", oneBatch, 200_000, 1);
    benchInternal("EL2_INTERNAL_10perBatch", tenBatch, 50_000, 10);
    benchUserCommandLifecycle(oneBatch, 100_000);
    benchEmptyRingOnProcessed(1_000_000);
    benchContention(oneBatch, 1, 200_000);
    benchContention(oneBatch, 2, 200_000);
    benchContention(oneBatch, 4, 200_000);
    System.out.println("=== DONE ===");
  }

  private static void benchInternal(
      final String label,
      final List<AppendEntry> batch,
      final int iterations,
      final int entriesPerBatch) {
    final var store = new NoopEventStore();
    final var fc =
        new FlowController(FlowControlParams.disabled(), System::nanoTime, EventLogMetrics.noop());
    final var seq =
        new PositionSequencer(store, fc, EventLogMetrics.noop(), 1 << 20, 1, Clock.systemUTC());
    // warmup
    for (int i = 0; i < 50_000; i++) {
      seq.tryAppend(WriteContext.INTERNAL, batch);
    }
    final long[] samples = new long[5];
    for (int r = 0; r < samples.length; r++) {
      final long t0 = System.nanoTime();
      for (int i = 0; i < iterations; i++) {
        seq.tryAppend(WriteContext.INTERNAL, batch);
      }
      samples[r] = System.nanoTime() - t0;
    }
    Arrays.sort(samples);
    final double nsPerBatch = (double) samples[samples.length / 2] / iterations;
    final double nsPerEntry = nsPerBatch / entriesPerBatch;
    System.out.printf(
        Locale.ROOT,
        "%-28s | %.1f ns/batch | %.1f ns/entry | %.0f batches/s%n",
        label,
        nsPerBatch,
        nsPerEntry,
        1e9 / nsPerBatch);
    seq.close();
  }

  private static void benchUserCommandLifecycle(
      final List<AppendEntry> batch, final int iterations) {
    final var store = new NoopEventStore();
    final var fc =
        new FlowController(FlowControlParams.defaults(), System::nanoTime, EventLogMetrics.noop());
    final var seq =
        new PositionSequencer(store, fc, EventLogMetrics.noop(), 1 << 20, 1, Clock.systemUTC());
    for (int i = 0; i < 50_000; i++) {
      final var res = (AppendResult.Appended) seq.tryAppend(WriteContext.USER_COMMAND, batch);
      fc.onProcessed(res.lastPosition());
    }
    final long[] samples = new long[5];
    for (int r = 0; r < samples.length; r++) {
      final long t0 = System.nanoTime();
      for (int i = 0; i < iterations; i++) {
        final var res = (AppendResult.Appended) seq.tryAppend(WriteContext.USER_COMMAND, batch);
        fc.onProcessed(res.lastPosition());
      }
      samples[r] = System.nanoTime() - t0;
    }
    Arrays.sort(samples);
    final double nsPerOp = (double) samples[samples.length / 2] / iterations;
    System.out.printf(
        Locale.ROOT,
        "%-28s | %.1f ns/op | %.0f ops/s%n",
        "EL3_USER_CMD_Lifecycle",
        nsPerOp,
        1e9 / nsPerOp);
    seq.close();
  }

  private static void benchEmptyRingOnProcessed(final int iterations) {
    final var fc =
        new FlowController(FlowControlParams.defaults(), System::nanoTime, EventLogMetrics.noop());
    for (int i = 0; i < 100_000; i++) {
      fc.onProcessed(i);
    }
    final long[] samples = new long[5];
    for (int r = 0; r < samples.length; r++) {
      final long t0 = System.nanoTime();
      for (int i = 0; i < iterations; i++) {
        fc.onProcessed(100_000L + r * iterations + i);
      }
      samples[r] = System.nanoTime() - t0;
    }
    Arrays.sort(samples);
    final double nsPerOp = (double) samples[samples.length / 2] / iterations;
    System.out.printf(Locale.ROOT, "%-28s | %.1f ns/op%n", "EL5_RingEmpty_onProcessed", nsPerOp);
  }

  private static void benchContention(
      final List<AppendEntry> batch, final int threads, final int perThread) throws Exception {
    final var store = new NoopEventStore();
    final var fc =
        new FlowController(FlowControlParams.disabled(), System::nanoTime, EventLogMetrics.noop());
    final var seq =
        new PositionSequencer(store, fc, EventLogMetrics.noop(), 1 << 20, 1, Clock.systemUTC());
    // warmup
    for (int i = 0; i < 50_000; i++) {
      seq.tryAppend(WriteContext.INTERNAL, batch);
    }
    final int total = threads * perThread;
    final double[] opsPerSec = new double[5];
    for (int r = 0; r < opsPerSec.length; r++) {
      final var barrier = new CyclicBarrier(threads);
      final var workers = new Thread[threads];
      final var elapsedNs = new AtomicLong();
      final long t0 = System.nanoTime();
      for (int p = 0; p < threads; p++) {
        workers[p] =
            Thread.ofPlatform()
                .start(
                    () -> {
                      try {
                        barrier.await();
                      } catch (final Exception e) {
                        throw new RuntimeException(e);
                      }
                      for (int i = 0; i < perThread; i++) {
                        seq.tryAppend(WriteContext.INTERNAL, batch);
                      }
                    });
      }
      for (final Thread t : workers) {
        t.join();
      }
      elapsedNs.set(System.nanoTime() - t0);
      opsPerSec[r] = total * 1e9 / elapsedNs.get();
    }
    Arrays.sort(opsPerSec);
    final double medianOps = opsPerSec[opsPerSec.length / 2];
    System.out.printf(
        Locale.ROOT,
        "%-28s | %.0f ops/s | %.1f ns/op%n",
        "EL4_Contention_" + threads + "T",
        medianOps,
        1e9 / medianOps * threads);
    seq.close();
  }

  private static AppendEntry entry(
      final long key, final BufferWriter meta, final BufferWriter value) {
    return new AppendEntry() {
      @Override
      public long key() {
        return key;
      }

      @Override
      public BufferWriter metadata() {
        return meta;
      }

      @Override
      public BufferWriter value() {
        return value;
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
  }

  private static final class NoopEventStore implements EventStore {
    @Override
    public EventStoreReader newReader() {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getLastCommittedPosition() {
      return 0;
    }

    @Override
    public void append(
        final long firstPosition,
        final long lastPosition,
        final BufferWriter block,
        final AppendListener listener) {}

    @Override
    public void addCommitListener(final CommitListener listener) {}

    @Override
    public void removeCommitListener(final CommitListener listener) {}
  }
}
