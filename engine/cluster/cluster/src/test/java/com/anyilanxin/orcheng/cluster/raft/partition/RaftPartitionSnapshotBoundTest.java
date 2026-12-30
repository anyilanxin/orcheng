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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.cluster.raft.partition;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.RUNTIME_DIRECTORY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.impl.RaftPartitionServer;
import com.anyilanxin.orcheng.cluster.raft.snapshot.constructable.RaftSnapshotProvider;
import com.anyilanxin.orcheng.cluster.raft.snapshot.raft.RaftSnapshotStore;
import com.anyilanxin.orcheng.cluster.raft.storage.log.IndexedRaftLogEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.log.RaftLogReader;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.ApplicationEntry;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class RaftPartitionSnapshotBoundTest {

  @AutoClose MeterRegistry registry = new SimpleMeterRegistry();

  private RaftPartition newPartition(final Path dir, final long floor) {
    final var id = new PartitionId("raft-partition", 1);
    final var meta = new PartitionMetadata(id, Set.of(), Map.of(), 1, null);
    final RaftSnapshotProvider<?> provider = mock(RaftSnapshotProvider.class);
    when(provider.getCompactionFloorPosition()).thenReturn(floor);
    final var partition =
        new RaftPartition(
            meta,
            new RaftPartitionConfig(),
            dir,
            dir.resolve(RUNTIME_DIRECTORY),
            registry,
            null,
            null,
            provider,
            null);
    final var snapshotStore = mock(RaftSnapshotStore.class);
    when(snapshotStore.getLatestSnapshot()).thenReturn(Optional.empty());
    try {
      final var field = RaftPartition.class.getDeclaredField("snapshotStore");
      field.setAccessible(true);
      field.set(partition, snapshotStore);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
    return partition;
  }

  private static IndexedRaftLogEntry appEntry(
      final long index, final long term, final long lowest, final long highest) {
    final var app = mock(ApplicationEntry.class);
    when(app.lowestPosition()).thenReturn(lowest);
    when(app.highestPosition()).thenReturn(highest);
    final var entry = mock(IndexedRaftLogEntry.class);
    when(entry.index()).thenReturn(index);
    when(entry.term()).thenReturn(term);
    when(entry.isApplicationEntry()).thenReturn(true);
    when(entry.getApplicationEntry()).thenReturn(app);
    return entry;
  }

  @Test
  void holdsBoundAtZeroWhenFloorIsZero(@TempDir final Path dir) {
    final var partition = newPartition(dir, 0L);
    final var server = mock(RaftPartitionServer.class);
    when(server.getCommitIndex()).thenReturn(50L);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(0L, 0L));
  }

  @Test
  void holdsBoundAtZeroWhenNoEntryExists(@TempDir final Path dir) {
    final var partition = newPartition(dir, 40L);
    final var server = mock(RaftPartitionServer.class);
    final var reader = mock(RaftLogReader.class);
    when(server.getCommitIndex()).thenReturn(50L);
    when(server.openReader()).thenReturn(reader);
    when(reader.hasNext()).thenReturn(false);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(0L, 0L));
  }

  @Test
  void holdsBoundAtZeroWhenEntryIsNotApplicationEntry(@TempDir final Path dir) {
    final var partition = newPartition(dir, 40L);
    final var server = mock(RaftPartitionServer.class);
    final var reader = mock(RaftLogReader.class);
    final var entry = mock(IndexedRaftLogEntry.class);
    when(entry.isApplicationEntry()).thenReturn(false);
    when(server.getCommitIndex()).thenReturn(50L);
    when(server.openReader()).thenReturn(reader);
    when(reader.hasNext()).thenReturn(true);
    when(reader.next()).thenReturn(entry);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(0L, 0L));
  }

  @Test
  void holdsBoundAtZeroWhenFirstEntryStartsAfterFloor(@TempDir final Path dir) {
    final var partition = newPartition(dir, 20L);
    final var server = mock(RaftPartitionServer.class);
    final var reader = mock(RaftLogReader.class);
    final var entry = appEntry(1L, 1L, 50L, 80L);
    when(server.getCommitIndex()).thenReturn(50L);
    when(server.openReader()).thenReturn(reader);
    when(reader.hasNext()).thenReturn(true);
    when(reader.next()).thenReturn(entry);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(0L, 0L));
  }

  @Test
  void retainsBatchWhenFloorFallsMidBatch(@TempDir final Path dir) {
    final var partition = newPartition(dir, 100L);
    final var server = mock(RaftPartitionServer.class);
    final var seekReader = mock(RaftLogReader.class);
    final var termReader = mock(RaftLogReader.class);
    final var midBatch = appEntry(5L, 2L, 50L, 150L);
    final var prevBatch = appEntry(4L, 2L, 10L, 49L);
    when(server.getCommitIndex()).thenReturn(10L);
    when(server.openReader()).thenReturn(seekReader, termReader);
    when(seekReader.hasNext()).thenReturn(true);
    when(seekReader.next()).thenReturn(midBatch);
    when(termReader.hasNext()).thenReturn(true);
    when(termReader.next()).thenReturn(prevBatch);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(4L, 2L));
  }

  @Test
  void allowsEntryWhenFloorCoversHighestPosition(@TempDir final Path dir) {
    final var partition = newPartition(dir, 150L);
    final var server = mock(RaftPartitionServer.class);
    final var reader = mock(RaftLogReader.class);
    final var entry = appEntry(5L, 3L, 50L, 150L);
    when(server.getCommitIndex()).thenReturn(10L);
    when(server.openReader()).thenReturn(reader);
    when(reader.hasNext()).thenReturn(true);
    when(reader.next()).thenReturn(entry);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(5L, 3L));
  }

  @Test
  void usesCommitIndexWhenUnconstrained(@TempDir final Path dir) {
    final var partition = newPartition(dir, Long.MAX_VALUE);
    final var server = mock(RaftPartitionServer.class);
    final var termReader = mock(RaftLogReader.class);
    final var entry = appEntry(10L, 4L, 200L, 210L);
    when(server.getCommitIndex()).thenReturn(10L);
    when(server.openReader()).thenReturn(termReader);
    when(termReader.hasNext()).thenReturn(true);
    when(termReader.next()).thenReturn(entry);

    final var bound = partition.snapshotBound(server, false);
    assertThat(bound).isEqualTo(new RaftPartition.SnapshotBound(10L, 4L));
  }
}
