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

import com.anyilanxin.orcheng.cluster.raft.journal.CheckedJournalException.FlushException;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalMetaStore;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalRecord;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * 懒数据映射（历史段装载即释放、首次读写自动重建）的行为不变量：重开日志后读写/游标/追加与立即映射语义完全一致。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class SegmentLazyMappingTest {

  private static final int MAX_SEGMENT_SIZE = 1024;
  private static final int RECORD_PAYLOAD_SIZE = 128;
  private static final int RECORD_COUNT = 32;
  private static final long FIRST_ASQN = 100;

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
  public void reopenedHistoricalSegmentReadsBackAllRecordsAfterLazyRemap() throws IOException, FlushException {
    writeRecords(openJournal());
    // 重开：装载后历史段映射已释放，读路径首次触达自动重建
    final var reopened = openJournal();
    try (var reader = reopened.openReader()) {
      for (var i = 1; i <= RECORD_COUNT; i++) {
        assertThat(reader.hasNext()).as("记录 %d 应存在（懒重建后）", i).isTrue();
        final JournalRecord record = reader.next();
        assertThat(record.index()).isEqualTo(i);
        assertThat(record.asqn()).isEqualTo(asqnOf(i));
      }
      assertThat(reader.hasNext()).isFalse();
    }
    reopened.close();
  }

  @Test
  public void reopenedJournalAppendsContinueFromRestoredCursor() throws IOException, FlushException {
    final var first = openJournal();
    writeRecords(first);
    first.close();

    // 重开后继续追加：末段游标从恢复点续写，索引连续
    final var second = openJournal();
    final var appended = second.append(asqnOf(RECORD_COUNT + 1), payloadWriter());
    assertThat(appended.index()).isEqualTo(RECORD_COUNT + 1);
    try (var reader = second.openReader()) {
      long seen = 0;
      while (reader.hasNext()) {
        seen = reader.next().index();
      }
      assertThat(seen).isEqualTo(RECORD_COUNT + 1);
    }
    second.close();
  }

  @Test
  public void reopenedJournalSeeksByAsqnAfterLazyRemap() throws IOException, FlushException {
    writeRecords(openJournal());
    final var reopened = openJournal();
    try (var reader = reopened.openReader()) {
      assertThat(reader.seekToAsqn(asqnOf(20))).isEqualTo(20);
      assertThat(reader.next().index()).isEqualTo(20);
    }
    reopened.close();
  }

  /* ---------- 辅助 ---------- */

  private SegmentedJournal openJournal() throws IOException {
    final var opened =
        SegmentedJournal.builder(meterRegistry)
            .withDirectory(temporaryFolder.getRoot())
            .withMaxSegmentSize(MAX_SEGMENT_SIZE)
            .withFreeDiskSpace(0)
            .withJournalIndexDensity(1)
            .withMetaStore(metaStore)
            .build();
    return opened;
  }

  private void writeRecords(final SegmentedJournal target) throws IOException, FlushException {
    for (var i = 1; i <= RECORD_COUNT; i++) {
      target.append(asqnOf(i), payloadWriter());
    }
    target.flush();
    target.close();
  }

  private static DirectBufferWriter payloadWriter() {
    final var payload = new byte[RECORD_PAYLOAD_SIZE];
    Arrays.fill(payload, (byte) 7);
    return DirectBufferWriter.writerFor(new UnsafeBuffer(payload));
  }

  private static long asqnOf(final long index) {
    return FIRST_ASQN + index - 1;
  }
}
