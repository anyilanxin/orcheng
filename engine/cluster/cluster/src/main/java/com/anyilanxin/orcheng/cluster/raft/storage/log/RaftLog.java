/*
 * Copyright 2017-present Open Networking Foundation
 * Copyright © 2020 camunda services GmbH (info@camunda.com)
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.cluster.raft.storage.log;

import static com.anyilanxin.orcheng.cluster.raft.journal.file.SegmentedJournal.ASQN_IGNORE;

import com.anyilanxin.orcheng.cluster.raft.journal.CheckedJournalException.FlushException;
import com.anyilanxin.orcheng.cluster.raft.journal.Journal;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalReader;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalRecord;
import com.anyilanxin.orcheng.cluster.raft.journal.SegmentInfo;
import com.anyilanxin.orcheng.cluster.raft.protocol.PersistedRaftRecord;
import com.anyilanxin.orcheng.cluster.raft.protocol.ReplicatableJournalRecord;
import com.anyilanxin.orcheng.cluster.raft.storage.log.RaftLogFlusher.Factory;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.RaftLogEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.serializer.RaftEntrySBESerializer;
import com.anyilanxin.orcheng.cluster.raft.storage.serializer.RaftEntrySerializer;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.Closeable;
import org.agrona.CloseHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Raft log. */
public final class RaftLog implements Closeable {
  private static final Logger LOGGER = LoggerFactory.getLogger(RaftLog.class);

  private record CommittedPositionCache(long commitIndex, long position) {}

  private final RaftEntrySerializer serializer = new RaftEntrySBESerializer();
  private final Journal journal;
  private final RaftLogFlusher flusher;
  private IndexedRaftLogEntry lastAppendedEntry;
  private volatile long commitIndex;
  private volatile CommittedPositionCache committedPositionCache;

  RaftLog(final Journal journal, final RaftLogFlusher flusher) {
    this.journal = journal;
    this.flusher = flusher;
  }

  /**
   * Returns a new Raft log builder.
   *
   * @return A new Raft log builder.
   */
  public static RaftLogBuilder builder(final MeterRegistry meterRegistry) {
    return new RaftLogBuilder(meterRegistry);
  }

  /**
   * Opens the reader that can read both committed and uncommitted entries.
   *
   * @return the reader
   */
  public RaftLogReader openUncommittedReader() {
    return new RaftLogUncommittedReader(journal.openReader());
  }

  /** 打开底层 JournalReader（供仅需检查 asqn/index 而跳过全量 SBE 解码的内部消费者复用）。 */
  public JournalReader openJournalReader() {
    return journal.openReader();
  }

  /**
   * Opens the reader that can only read committed entries.
   *
   * @return the reader
   */
  public RaftLogReader openCommittedReader() {
    return new RaftLogCommittedReader(this, new RaftLogUncommittedReader(journal.openReader()));
  }

  public boolean isOpen() {
    return journal.isOpen();
  }

  /**
   * Compacts the journal up to the given index.
   *
   * <p>The semantics of compaction are not specified by this interface.
   *
   * @param index The index up to which to compact the journal.
   * @return true if anything was deleted, false otherwise
   */
  public boolean deleteUntil(final long index) {
    return journal.deleteUntil(index);
  }

  /**
   * Returns the Raft log commit index.
   *
   * @return The Raft log commit index.
   */
  public long getCommitIndex() {
    return commitIndex;
  }

  /**
   * Commits entries up to the given index.
   *
   * @param index The index up to which to commit entries.
   */
  public void setCommitIndex(final long index) {
    final long previous = commitIndex;
    final IndexedRaftLogEntry last = lastAppendedEntry;
    final CommittedPositionCache prevCache = committedPositionCache;
    if (index > previous && last != null && last.index() == index) {
      if (last.isApplicationEntry()) {
        committedPositionCache =
            new CommittedPositionCache(index, last.getApplicationEntry().highestPosition());
      } else if (prevCache != null && prevCache.commitIndex() == index - 1) {
        committedPositionCache = new CommittedPositionCache(index, prevCache.position());
      } else {
        committedPositionCache = null;
      }
    } else if (prevCache == null || prevCache.commitIndex() != index) {
      committedPositionCache = null;
    }
    commitIndex = index;
  }

  /**
   * 最后已提交 position：末个已提交应用条目的 highestPosition，无已提交应用条目返回 0（position 从 1 起）。
   *
   * <p>热路径优先命中随 {@link #setCommitIndex(long)} 同步维护的 O(1) 缓存，避免每次提交在 raft-server 线程上 重复新建 reader
   * 与顺扫段帧；缓存未命中（冷启动/批量非末端提交/截断后）回退 index 寻位并回填缓存。
   */
  public long getLastCommittedPosition() {
    final long targetIndex = commitIndex;
    final CommittedPositionCache cached = committedPositionCache;
    if (cached != null && cached.commitIndex() == targetIndex) {
      return cached.position();
    }
    long index = targetIndex;
    long resolved = 0;
    try (final RaftLogReader reader = openUncommittedReader()) {
      while (index >= journal.getFirstIndex()) {
        reader.seek(index);
        if (!reader.hasNext()) {
          break;
        }
        final IndexedRaftLogEntry entry = reader.next();
        if (entry.isApplicationEntry()) {
          resolved = entry.getApplicationEntry().highestPosition();
          break;
        }
        index--;
      }
    }
    if (commitIndex == targetIndex) {
      committedPositionCache = new CommittedPositionCache(targetIndex, resolved);
    }
    return resolved;
  }

  public boolean flushesDirectly() {
    return flusher.isDirect();
  }

  public long getFirstIndex() {
    return journal.getFirstIndex();
  }

  public long getLastIndex() {
    return journal.getLastIndex();
  }

  public IndexedRaftLogEntry getLastEntry() {
    if (lastAppendedEntry == null) {
      readLastEntry();
    }

    return lastAppendedEntry;
  }

  private void readLastEntry() {
    try (final var reader = openUncommittedReader()) {
      reader.seekToLast();
      if (reader.hasNext()) {
        lastAppendedEntry = reader.next();
      }
    }
  }

  public boolean isEmpty() {
    return journal.isEmpty();
  }

  public IndexedRaftLogEntry append(final RaftLogEntry entry) {
    final JournalRecord journalRecord =
        journal.append(
            entry.getLowestAsqn().orElse(ASQN_IGNORE),
            entry.entry().toSerializable(entry.term(), serializer));

    lastAppendedEntry = new IndexedRaftLogEntryImpl(entry.term(), entry.entry(), journalRecord);
    return lastAppendedEntry;
  }

  public IndexedRaftLogEntry append(final PersistedRaftRecord entry) {
    journal.append(entry);

    final RaftLogEntry raftEntry = serializer.readRaftLogEntry(entry.data());
    lastAppendedEntry = new IndexedRaftLogEntryImpl(entry.term(), raftEntry.entry(), entry);
    return lastAppendedEntry;
  }

  public IndexedRaftLogEntry append(final ReplicatableJournalRecord entry) {
    final var writtenRecord = journal.append(entry.checksum(), entry.serializedJournalRecord());

    lastAppendedEntry = IndexedRaftLogEntryImpl.lazy(entry.term(), writtenRecord);
    return lastAppendedEntry;
  }

  public void reset(final long index) {
    if (index < commitIndex) {
      throw new IllegalStateException(
          String.format(
              """
              Expected to delete index after %d, but it is lower than the commit index %d.\
              Deleting committed entries can lead to inconsistencies and is prohibited.\
              This can happen if a quorum of nodes has experienced data loss and became leader.\
              This situation probably requires manual intervention to resume operations\
              """,
              index, commitIndex));
    }
    journal.reset(index);
    lastAppendedEntry = null;
    committedPositionCache = null;
  }

  public void deleteAfter(final long index) throws FlushException {
    if (index < commitIndex) {
      throw new IllegalStateException(
          String.format(
              """
                Expected to delete index after %d, but it is lower than the commit index %d.\
                Deleting committed entries can lead to inconsistencies and is prohibited.\
              This can happen if a quorum of nodes has experienced data loss and became leader.\
              This situation probably requires manual intervention to resume operations\
              """,
              index, commitIndex));
    }
    journal.deleteAfter(index);
    lastAppendedEntry = null;
    committedPositionCache = null;

    // we have to force-flush here to ensure the truncated log is durably represented on disk
    forceFlush();
  }

  /**
   * Flushes the underlying journal using the configured flushing strategy. For guarantees, refer to
   * the configured {@link RaftLogFlusher}.
   */
  public void flush() throws FlushException {
    flusher.flush(journal);
  }

  /**
   * 直刷日志：返回即保证自上次刷盘以来的全部追加数据已持久化。
   *
   * <p>配置的刷盘策略本身为直刷（{@code isDirect()}）时直接复用——行为等价，且让测试注入的 计数 flusher
   * 可观测提交路径；否则强制绕过配置策略走共享直刷单例，保证提交路径的持久性 不依赖延迟刷盘策略（保序 group commit 的前提）。
   */
  public void forceFlush() throws FlushException {
    if (flusher.isDirect()) {
      flusher.flush(journal);
    } else {
      Factory.DIRECT.flush(journal);
    }
  }

  @Override
  public void close() {
    CloseHelper.closeAll(
        error -> LOGGER.warn("Unexpected error while closing the Raft log", error),
        flusher,
        journal);
  }

  @Override
  public String toString() {
    return "RaftLog{"
        + "journal="
        + journal
        + ", serializer="
        + serializer
        + ", lastAppendedEntry="
        + lastAppendedEntry
        + ", commitIndex="
        + commitIndex
        + '}';
  }

  public SegmentInfo getTailSegments(final long index) {
    return journal.getTailSegments(index);
  }
}
