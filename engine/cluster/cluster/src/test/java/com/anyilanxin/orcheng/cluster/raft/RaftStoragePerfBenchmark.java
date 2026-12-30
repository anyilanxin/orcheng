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
package com.anyilanxin.orcheng.cluster.raft;

import com.anyilanxin.orcheng.cluster.raft.journal.JournalMetaStore;
import com.anyilanxin.orcheng.cluster.raft.journal.file.SegmentedJournal;
import com.anyilanxin.orcheng.cluster.raft.snapshot.SimpleFileVerificationChecksums;
import com.anyilanxin.orcheng.cluster.raft.snapshot.SnapshotFileInfo;
import com.anyilanxin.orcheng.cluster.raft.snapshot.impl.DefaultSnapshotFileInfoProvider;
import com.anyilanxin.orcheng.cluster.raft.snapshot.impl.FileSnapshotChunkReader;
import com.anyilanxin.orcheng.cluster.raft.storage.system.BusinessMetaStore;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.utils.FileUtil;
import org.agrona.concurrent.UnsafeBuffer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Raft 存储与快照性能基准入口（独立 main，不参与 JUnit 测试）。
 *
 * <p>实测：SegmentedJournal 范围 flush 延迟、多历史段冷启动耗时与常驻堆增量、BusinessMetaStore 单次原子 fsync、
 * Snapshot CRC32（128 KiB vs 8 KiB 基线）以及 FileSnapshotChunkReader 复用 FileChannel 吞吐对照。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class RaftStoragePerfBenchmark {

  private RaftStoragePerfBenchmark() {}

  public static void main(final String[] args) throws Exception {
    System.out.printf(
        Locale.ROOT,
        "ENV: JDK=%s | OS=%s %s | CPUs=%d | MaxHeap=%dMB%n",
        System.getProperty("java.version"),
        System.getProperty("os.name"),
        System.getProperty("os.arch"),
        Runtime.getRuntime().availableProcessors(),
        Runtime.getRuntime().maxMemory() / (1024 * 1024));
    System.out.println("=== Raft Storage & Snapshot Benchmark (post fix/raft-eventlog-all) ===");

    final Path tmp = Files.createTempDirectory("raft-perf-");
    try {
      benchJournalRangeFlush(tmp.resolve("j1"));
      coolDown();
      benchJournalColdStartAndHeap(tmp.resolve("j2"));
      coolDown();
      benchBusinessMetaStore(tmp.resolve("bms"));
      coolDown();
      benchSnapshotCrcAndChunkRead(tmp.resolve("snap"));
    } finally {
      FileUtil.deleteTreeIfExists(tmp);
    }
    System.out.println("=== DONE ===");
  }

  private static void benchJournalRangeFlush(final Path dir) throws Exception {
    Files.createDirectories(dir);
    final var payload = new byte[512];
    Arrays.fill(payload, (byte) 0x5A);
    final var meta = new MemoryMetaStore();
    try (final var journal =
        SegmentedJournal.builder(new SimpleMeterRegistry())
            .withDirectory(dir.toFile())
            .withMaxSegmentSize(32 * 1024 * 1024)
            .withMetaStore(meta)
            .build()) {
      final var writer = new DirectBufferWriter().wrap(new UnsafeBuffer(payload));
      // warmup
      for (int i = 0; i < 20; i++) {
        journal.append(i + 1L, writer);
        journal.flush();
      }

      for (final int batchSize : new int[] {1, 16, 64}) {
        final int rounds = 40;
        final long[] flushUs = new long[rounds];
        long asqn = journal.getLastIndex() + 1;
        long totalBytes = 0;
        final long startNs = System.nanoTime();
        for (int r = 0; r < rounds; r++) {
          for (int b = 0; b < batchSize; b++) {
            journal.append(asqn, writer);
            asqn++;
            totalBytes += payload.length;
          }
          final long f0 = System.nanoTime();
          journal.flush();
          flushUs[r] = (System.nanoTime() - f0) / 1_000;
        }
        final long elapsedNs = System.nanoTime() - startNs;
        Arrays.sort(flushUs);
        System.out.printf(
            Locale.ROOT,
            "%-28s | batch=%2d | %.0f rec/s | %.2f MB/s | flush p50=%.2fms p95=%.2fms p99=%.2fms%n",
            "J1_Journal_RangeFlush",
            batchSize,
            (rounds * batchSize) * 1e9 / elapsedNs,
            (totalBytes / (1024.0 * 1024.0)) / (elapsedNs / 1e9),
            pct(flushUs, 50) / 1000.0,
            pct(flushUs, 95) / 1000.0,
            pct(flushUs, 99) / 1000.0);
      }
    }
  }

  private static void benchJournalColdStartAndHeap(final Path dir) throws Exception {
    Files.createDirectories(dir);
    final int segSize = 8 * 1024 * 1024;
    final int targetSegments = 8;
    final var payload = new byte[4096];
    final var meta = new MemoryMetaStore();
    try (final var journal =
        SegmentedJournal.builder(new SimpleMeterRegistry())
            .withDirectory(dir.toFile())
            .withMaxSegmentSize(segSize)
            .withMetaStore(meta)
            .build()) {
      final var writer = new DirectBufferWriter().wrap(new UnsafeBuffer(payload));
      long asqn = 1;
      // 填满 ~8 个 8MiB 段 (总计 ~64MiB)
      while (Files.list(dir).filter(p -> p.toString().endsWith(".log")).count() < targetSegments) {
        journal.append(asqn, writer);
        asqn++;
      }
      journal.flush();
    }

    final long segCount = Files.list(dir).filter(p -> p.toString().endsWith(".log")).count();
    final long diskMb = segCount * (segSize / (1024 * 1024));
    coolDown();
    final long heapBefore = usedHeapBytes();
    final long t0 = System.nanoTime();
    try (final var reopened =
        SegmentedJournal.builder(new SimpleMeterRegistry())
            .withDirectory(dir.toFile())
            .withMaxSegmentSize(segSize)
            .withMetaStore(meta)
            .build()) {
      final long openMs = (System.nanoTime() - t0) / 1_000_000;
      coolDown();
      final long heapRetainedMb = (usedHeapBytes() - heapBefore) / (1024 * 1024);
      System.out.printf(
          Locale.ROOT,
          "%-28s | segments=%d (~%dMB disk) | open=%dms | retainedHeap=%dMB | lastIndex=%d%n",
          "J2_ColdStart_TailLoad",
          segCount,
          diskMb,
          openMs,
          heapRetainedMb,
          reopened.getLastIndex());
    }
  }

  private static void benchBusinessMetaStore(final Path dir) throws Exception {
    Files.createDirectories(dir);
    final var entries = Map.of("k1", "v1", "k2", "v2", "k3", "v3");
    try (final var store = BusinessMetaStore.open(dir.toFile(), "bench")) {
      for (int i = 0; i < 10; i++) {
        store.store(i, 1, entries);
      }
      final int rounds = 40;
      final long[] latUs = new long[rounds];
      for (int r = 0; r < rounds; r++) {
        final long t0 = System.nanoTime();
        store.store(10 + r, 1, entries);
        latUs[r] = (System.nanoTime() - t0) / 1_000;
      }
      Arrays.sort(latUs);
      System.out.printf(
          Locale.ROOT,
          "%-28s | rounds=%d | p50=%.2fms p95=%.2fms p99=%.2fms%n",
          "J3_BusinessMetaStore_Store",
          rounds,
          pct(latUs, 50) / 1000.0,
          pct(latUs, 95) / 1000.0,
          pct(latUs, 99) / 1000.0);
    }
  }

  private static void benchSnapshotCrcAndChunkRead(final Path dir) throws Exception {
    Files.createDirectories(dir);
    final Path file = dir.resolve("000001.sst");
    final int size = 64 * 1024 * 1024;
    final byte[] chunk = new byte[1024 * 1024];
    Arrays.fill(chunk, (byte) 0x3C);
    try (final var ch =
        FileChannel.open(
            file, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
      for (int i = 0; i < 64; i++) {
        ch.write(ByteBuffer.wrap(chunk));
      }
      ch.force(true);
    }

    // CRC32: 8 KiB baseline vs 128 KiB (new)
    final long crc8kNs;
    {
      final long t0 = System.nanoTime();
      crc32WithBuffer(file, 8 * 1024);
      crc8kNs = System.nanoTime() - t0;
    }
    final long crc128kNs;
    final long crc;
    {
      final long t0 = System.nanoTime();
      crc = DefaultSnapshotFileInfoProvider.crc32Of(file);
      crc128kNs = System.nanoTime() - t0;
    }
    System.out.printf(
        Locale.ROOT,
        "%-28s | 8KB=%.1fms (%.0f MB/s) | 128KB=%.1fms (%.0f MB/s)%n",
        "SP1_CRC32_64MiB",
        crc8kNs / 1e6,
        64.0 / (crc8kNs / 1e9),
        crc128kNs / 1e6,
        64.0 / (crc128kNs / 1e9));

    // Chunk read: open-per-chunk baseline vs cached FileChannel (new)
    final long openPerChunkNs;
    {
      final ByteBuffer buf = ByteBuffer.allocate(1024 * 1024);
      final long t0 = System.nanoTime();
      for (long off = 0; off < size; off += 1024 * 1024) {
        try (final var ch = FileChannel.open(file, StandardOpenOption.READ)) {
          buf.clear();
          ch.read(buf, off);
        }
      }
      openPerChunkNs = System.nanoTime() - t0;
    }
    final long cachedChannelNs;
    {
      final var fileMap = Map.of("000001.sst", new SnapshotFileInfo(crc, (long) size));
      final SimpleFileVerificationChecksums checksums =
          new SimpleFileVerificationChecksums() {
            @Override
            public Map<String, SnapshotFileInfo> getFileInfos() {
              return fileMap;
            }

            @Override
            public long getCombinedChecksum() {
              return crc;
            }
          };
      try (final var reader = new FileSnapshotChunkReader(dir, checksums)) {
        final long t0 = System.nanoTime();
        while (reader.hasNext()) {
          reader.next();
        }
        cachedChannelNs = System.nanoTime() - t0;
      }
    }
    System.out.printf(
        Locale.ROOT,
        "%-28s | openPerChunk=%.1fms (%.0f MB/s) | cachedChannel=%.1fms (%.0f MB/s)%n",
        "SP2_ChunkRead_64MiB",
        openPerChunkNs / 1e6,
        64.0 / (openPerChunkNs / 1e9),
        cachedChannelNs / 1e6,
        64.0 / (cachedChannelNs / 1e9));
  }

  private static void crc32WithBuffer(final Path file, final int bufSize) throws IOException {
    final var crc = new CRC32();
    try (final var in = Files.newInputStream(file)) {
      final var buf = new byte[bufSize];
      int n;
      while ((n = in.read(buf)) != -1) {
        crc.update(buf, 0, n);
      }
    }
  }

  private static void coolDown() throws InterruptedException {
    System.gc();
    Thread.sleep(150);
  }

  private static long usedHeapBytes() {
    final var rt = Runtime.getRuntime();
    return rt.totalMemory() - rt.freeMemory();
  }

  private static long pct(final long[] sorted, final int p) {
    final int idx = Math.min(sorted.length - 1, (int) Math.ceil(sorted.length * p / 100.0) - 1);
    return sorted[Math.max(0, idx)];
  }

  private static final class MemoryMetaStore implements JournalMetaStore {
    private volatile long lastFlushed = -1;

    @Override
    public void storeLastFlushedIndex(final long index) {
      lastFlushed = index;
    }

    @Override
    public long loadLastFlushedIndex() {
      return lastFlushed;
    }

    @Override
    public boolean hasLastFlushedIndex() {
      return lastFlushed > 0;
    }

    @Override
    public void resetLastFlushedIndex() {
      lastFlushed = -1;
    }
  }
}
