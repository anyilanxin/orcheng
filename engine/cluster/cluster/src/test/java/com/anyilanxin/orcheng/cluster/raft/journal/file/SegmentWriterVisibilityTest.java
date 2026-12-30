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
package com.anyilanxin.orcheng.cluster.raft.journal.file;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.anyilanxin.orcheng.cluster.raft.journal.JournalMetaStore;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalRecord;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.concurrent.UnsafeBuffer;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * 写侧状态的跨线程可见性契约：读线程必须观察到单调递增的 lastIndex，并能完整读出并发追加的记录。
 *
 * <p>SegmentWriter 的 {@code lastEntry}/{@code lastEntryPosition} 会被读线程经由 {@code
 * Segment#lastIndex()} 访问，字段必须保证可见性（volatile）。内存可见性缺陷无法确定性复现，
 * 本测试作为并发契约的回归守卫。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class SegmentWriterVisibilityTest {

  private static final int MAX_SEGMENT_SIZE = 8192;
  private static final int RECORD_PAYLOAD_SIZE = 128;
  private static final int RECORD_COUNT = 500;

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
  private final JournalMetaStore metaStore = new JournalMetaStore.InMemory();

  private SegmentedJournal journal;

  @After
  public void tearDown() {
    if (journal != null && journal.isOpen()) {
      journal.close();
    }
    meterRegistry.close();
  }

  @Test
  public void lastIndexIsMonotonicAndConvergentForConcurrentReaders() throws Exception {
    final var directory = temporaryFolder.newFolder();
    journal =
        SegmentedJournal.builder(meterRegistry)
            .withDirectory(directory)
            .withMaxSegmentSize(MAX_SEGMENT_SIZE)
            .withFreeDiskSpace(0)
            .withMetaStore(metaStore)
            .build();

    final var appenderDone = new CountDownLatch(1);
    final var failure = new AtomicBoolean(false);
    final var observedMaxIndex = new AtomicLong(0);

    final var appender =
        new Thread(
            () -> {
              try {
                for (var i = 0; i < RECORD_COUNT; i++) {
                  appendRecord();
                }
              } catch (final Exception e) {
                failure.set(true);
              } finally {
                appenderDone.countDown();
              }
            },
            "visibility-test-appender");
    appender.start();

    // 读线程持续采样 lastIndex：只允许单调不减，且不能观察到超过写入总量的幻影索引
    while (!appenderDone.await(10, TimeUnit.MILLISECONDS)) {
      final var observed = journal.getLastIndex();
      if (observed < observedMaxIndex.get() || observed > RECORD_COUNT) {
        failure.set(true);
        break;
      }
      observedMaxIndex.set(observed);
    }
    appender.join();
    assertThat(failure.get()).as("appender or observer failed").isFalse();

    // 写入完成后，lastIndex 必须收敛到确切值
    await("last index must converge to appended count")
        .atMost(Duration.ofSeconds(10))
        .until(() -> journal.getLastIndex() == RECORD_COUNT);
    assertThat(observedMaxIndex.get()).isLessThanOrEqualTo(RECORD_COUNT);

    // 读取器必须能从头到尾完整读出并发追加的记录（覆盖 SegmentReader.hasNext 的跨线程路径）
    try (var reader = journal.openReader()) {
      reader.seekToFirst();
      var count = 0;
      var previousIndex = 0L;
      while (reader.hasNext()) {
        final JournalRecord record = reader.next();
        assertThat(record.index()).isEqualTo(previousIndex + 1);
        previousIndex = record.index();
        count++;
      }
      assertThat(count).isEqualTo(RECORD_COUNT);
    }
  }

  private void appendRecord() {
    final var payload = new byte[RECORD_PAYLOAD_SIZE];
    Arrays.fill(payload, (byte) 7);
    journal.append(DirectBufferWriter.writerFor(new UnsafeBuffer(payload)));
  }

  @Test
  public void versionByteWrittenBeforeAppendedBytesAdvancesAndRollbackRewindsFlushPosition()
      throws Exception {
    final Path segmentFile = temporaryFolder.newFolder("seg-commit").toPath().resolve("seg-1.log");
    final var descriptor =
        SegmentDescriptor.builder()
            .withId(1)
            .withIndex(1)
            .withMaxSegmentSize(MAX_SEGMENT_SIZE)
            .build();
    final var delegate = new SparseJournalIndex(1);
    final var failNextIndex = new AtomicBoolean(false);
    final var observedValidVersionWhenIndexed = new AtomicBoolean(false);
    final Segment[] segmentRef = new Segment[1];

    final JournalIndex observingIndex =
        new JournalIndex() {
          @Override
          public void index(final JournalRecord record, final int position) {
            // 此时 appendedBytes 已推进，验证磁盘映射中该位置的提交版本字节已为有效值（非 0）
            final Segment seg = segmentRef[0];
            assertThat(seg.appendedBytes()).isGreaterThan(0);
            try {
              // 模拟并发 DelayedFlusher 在 publishLastWrittenEntry 期间刷盘并推进 lastFlushedPosition
              seg.flush();
              try (FileChannel ch = FileChannel.open(segmentFile, StandardOpenOption.READ)) {
                final ByteBuffer oneByte = ByteBuffer.allocate(1);
                ch.read(oneByte, position);
                observedValidVersionWhenIndexed.set(oneByte.get(0) != 0);
              }
            } catch (final Exception e) {
              throw new RuntimeException(e);
            }
            if (failNextIndex.get()) {
              throw new IllegalStateException("simulated index failure");
            }
            delegate.index(record, position);
          }

          @Override
          public @Nullable IndexInfo lookup(final long index) {
            return delegate.lookup(index);
          }

          @Override
          public @Nullable Long lookupAsqn(final long asqn) {
            return delegate.lookupAsqn(asqn);
          }

          @Override
          public @Nullable Long lookupAsqn(final long asqn, final long indexUpperBound) {
            return delegate.lookupAsqn(asqn, indexUpperBound);
          }

          @Override
          public void deleteAfter(final long indexExclusive) {
            delegate.deleteAfter(indexExclusive);
          }

          @Override
          public void deleteUntil(final long indexExclusive) {
            delegate.deleteUntil(indexExclusive);
          }

          @Override
          public void clear() {
            delegate.clear();
          }

          @Override
          public boolean hasIndexed(final long index) {
            return delegate.hasIndexed(index);
          }

          @Override
          public List<IndexInfo> entriesInRange(final long firstIndex, final long lastIndex) {
            return delegate.entriesInRange(firstIndex, lastIndex);
          }

          @Override
          public void indexAll(final List<IndexInfo> entries) {
            delegate.indexAll(entries);
          }
        };

    final SegmentLoader loader = new SegmentLoader(0, new JournalMetrics("test", meterRegistry));
    try (Segment segment = loader.createSegment(segmentFile, descriptor, 0, observingIndex)) {
      segmentRef[0] = segment;
      final byte[] payload = new byte[64];
      Arrays.fill(payload, (byte) 5);

      // 1. 正常追加：index 回调（位于 syncAppendedBytes 之后）必须已观察到非零提交版本字节
      final var first =
          segment.writer().append(1L, DirectBufferWriter.writerFor(new UnsafeBuffer(payload)));
      assertThat(first.isRight()).isTrue();
      assertThat(observedValidVersionWhenIndexed.get()).isTrue();
      final int afterFirstAppended = segment.appendedBytes();
      final int startPositionOfSecond = segment.descriptor().encodingLength() + afterFirstAppended;

      // 2. 索引阶段抛异常回滚：即使期间 flush 已把 lastFlushedPosition 推过第二条，回滚必须将
      //    appendedBytes 与 lastFlushedPosition 一起回退至 startPositionOfSecond，且版本字节归零
      failNextIndex.set(true);
      assertThatThrownBy(
              () ->
                  segment
                      .writer()
                      .append(2L, DirectBufferWriter.writerFor(new UnsafeBuffer(payload))))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("simulated index failure");

      assertThat(segment.appendedBytes()).isEqualTo(afterFirstAppended);
      assertThat(segment.lastFlushedPosition()).isLessThanOrEqualTo(startPositionOfSecond);
      assertThat(segment.lastIndex()).isEqualTo(1L);

      // 3. 回滚后后续正常追加仍可无损写入并回读
      failNextIndex.set(false);
      final var second =
          segment.writer().append(2L, DirectBufferWriter.writerFor(new UnsafeBuffer(payload)));
      assertThat(second.isRight()).isTrue();
      assertThat(second.get().index()).isEqualTo(2L);
      final SegmentReader reader = segment.createReader(true);
      assertThat(reader.hasNext()).isTrue();
      assertThat(reader.next().index()).isEqualTo(1L);
      assertThat(reader.hasNext()).isTrue();
      assertThat(reader.next().index()).isEqualTo(2L);
      assertThat(reader.hasNext()).isFalse();
    }
  }
}
