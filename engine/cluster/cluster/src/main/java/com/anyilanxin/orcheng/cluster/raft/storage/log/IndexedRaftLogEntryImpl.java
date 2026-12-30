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

import com.anyilanxin.orcheng.cluster.raft.journal.JournalRecord;
import com.anyilanxin.orcheng.cluster.raft.protocol.PersistedRaftRecord;
import com.anyilanxin.orcheng.cluster.raft.protocol.ReplicatableJournalRecord;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.ApplicationEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.RaftEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.serializer.RaftEntrySBESerializer;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/** Indexed journal entry. Supports lazy deserialization of {@link RaftEntry} on follower append. */
final class IndexedRaftLogEntryImpl implements IndexedRaftLogEntry {

  private static final ThreadLocal<RaftEntrySBESerializer> SERIALIZER =
      ThreadLocal.withInitial(RaftEntrySBESerializer::new);

  private final long index;
  private final long term;
  private final JournalRecord record;
  private volatile @Nullable RaftEntry entry;

  IndexedRaftLogEntryImpl(final long term, final RaftEntry entry, final JournalRecord record) {
    this(record.index(), term, Objects.requireNonNull(entry, "entry must not be null"), record);
  }

  private IndexedRaftLogEntryImpl(
      final long index,
      final long term,
      final @Nullable RaftEntry entry,
      final JournalRecord record) {
    this.index = index;
    this.term = term;
    this.entry = entry;
    this.record = record;
  }

  static IndexedRaftLogEntryImpl lazy(final long term, final JournalRecord record) {
    return new IndexedRaftLogEntryImpl(record.index(), term, null, record);
  }

  @Override
  public long index() {
    return index;
  }

  @Override
  public long term() {
    return term;
  }

  @Override
  public RaftEntry entry() {
    RaftEntry current = entry;
    if (current == null) {
      synchronized (this) {
        current = entry;
        if (current == null) {
          current = SERIALIZER.get().readRaftLogEntry(record.data()).entry();
          entry = current;
        }
      }
    }
    return current;
  }

  JournalRecord record() {
    return record;
  }

  @Override
  public boolean isApplicationEntry() {
    return entry() instanceof ApplicationEntry;
  }

  @Override
  public ApplicationEntry getApplicationEntry() {
    return (ApplicationEntry) entry();
  }

  @Override
  public PersistedRaftRecord getPersistedRaftRecord() {
    final byte[] serializedRaftLogEntry = new byte[record.data().capacity()];
    record.data().getBytes(0, serializedRaftLogEntry);
    return new PersistedRaftRecord(
        term, index, record.asqn(), record.checksum(), serializedRaftLogEntry);
  }

  @Override
  public ReplicatableJournalRecord getReplicatableJournalRecord() {
    final byte[] serializedRecord = new byte[record.serializedRecord().capacity()];
    record.serializedRecord().getBytes(0, serializedRecord);
    return new ReplicatableJournalRecord(term, index, record.checksum(), serializedRecord);
  }

  @Override
  public int size() {
    return record.size();
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof final IndexedRaftLogEntryImpl other)) {
      return false;
    }
    return index == other.index
        && term == other.term
        && Objects.equals(entry(), other.entry())
        && Objects.equals(record, other.record);
  }

  @Override
  public int hashCode() {
    return Objects.hash(index, term, entry(), record);
  }

  @Override
  public String toString() {
    return "IndexedRaftLogEntryImpl[index="
        + index
        + ", term="
        + term
        + ", entry="
        + entry
        + ", record="
        + record
        + "]";
  }
}
