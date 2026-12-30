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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.raft.cluster.RaftMember;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.DefaultRaftMember;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.RaftClusterContext;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.RaftMemberContext;
import com.anyilanxin.orcheng.cluster.raft.journal.JournalMetaStore.InMemory;
import com.anyilanxin.orcheng.cluster.raft.metadata.BusinessMetaManager;
import com.anyilanxin.orcheng.cluster.raft.snapshot.SimpleFileVerificationChecksums;
import com.anyilanxin.orcheng.cluster.raft.snapshot.SnapshotFileInfo;
import com.anyilanxin.orcheng.cluster.raft.snapshot.impl.FileSnapshotChunkReader;
import com.anyilanxin.orcheng.cluster.raft.snapshot.transfer.SnapshotChunkBatcher;
import com.anyilanxin.orcheng.cluster.raft.storage.RaftStorage;
import com.anyilanxin.orcheng.cluster.raft.storage.log.RaftLog;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.BusinessMetaEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.RaftLogEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.log.entry.SerializedApplicationEntry;
import com.anyilanxin.orcheng.cluster.raft.storage.system.BusinessMetaStore;
import com.anyilanxin.orcheng.cluster.raft.storage.system.MetaStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName("Raft 加固回归测试")
class RaftHardeningRegressionTest {

  @TempDir Path tempDir;

  @Test
  @DisplayName("P0-R2: MetaStore.storeTermAndVote 单次原子写入新任期与清空投票")
  void metaStoreStoresTermAndVoteAtomically() throws Exception {
    final var registry = new SimpleMeterRegistry();
    final var storage =
        RaftStorage.builder(registry)
            .withDirectory(tempDir.toFile())
            .withPrefix("meta-test")
            .build();
    try (final var meta = new MetaStore(storage, registry)) {
      meta.storeTermAndVote(5L, MemberId.from("node-a"));
      assertThat(meta.loadTerm()).isEqualTo(5L);
      assertThat(meta.loadVote()).isEqualTo(MemberId.from("node-a"));

      meta.storeTermAndVote(6L, null);
    }
    try (final var reopened = new MetaStore(storage, registry)) {
      assertThat(reopened.loadTerm()).isEqualTo(6L);
      assertThat(reopened.loadVote()).isNull();
    }
    registry.close();
  }

  @Test
  @DisplayName("P1-R4: RaftMemberContext 替换/重置/关闭均关闭旧 SnapshotChunkBatcher")
  void raftMemberContextClosesReplacedSnapshotChunkBatcher() throws Exception {
    final var member =
        new DefaultRaftMember(MemberId.from("m1"), RaftMember.Type.ACTIVE, Instant.now());
    final var clusterCtx = mock(RaftClusterContext.class);
    final var ctor =
        RaftMemberContext.class.getDeclaredConstructor(
            DefaultRaftMember.class, RaftClusterContext.class, int.class);
    ctor.setAccessible(true);
    final var ctx = ctor.newInstance(member, clusterCtx, 4);
    final var batcher1 = mock(SnapshotChunkBatcher.class);
    final var batcher2 = mock(SnapshotChunkBatcher.class);
    ctx.setSnapshotChunkBatcher(batcher1);
    ctx.setSnapshotChunkBatcher(batcher2);
    verify(batcher1, times(1)).close();

    ctx.closeReplicationContext();
    verify(batcher2, times(1)).close();
    assertThat(ctx.getSnapshotChunkBatcher()).isNull();
  }

  @Test
  @DisplayName("P2-R3: FileSnapshotChunkReader 在 seek(rebuildFrom) 后 reset() 恢复完整前缀")
  void fileSnapshotChunkReaderResetRestoresPrefixAfterPartialRebuild() throws Exception {
    final Path file = tempDir.resolve("data.bin");
    final byte[] payload = new byte[100];
    for (int i = 0; i < payload.length; i++) {
      payload[i] = (byte) i;
    }
    Files.write(file, payload);
    final SimpleFileVerificationChecksums checksums =
        new SimpleFileVerificationChecksums() {
          @Override
          public Map<String, SnapshotFileInfo> getFileInfos() {
            return Map.of("data.bin", new SnapshotFileInfo(1L, (long) payload.length));
          }

          @Override
          public long getCombinedChecksum() {
            return 1L;
          }
        };
    try (final var reader = new FileSnapshotChunkReader(tempDir, checksums)) {
      reader.setMaximumChunkSize(30);
      // seek 到非对齐偏移，触发 rebuildFrom 裁掉前缀
      reader.seek(ByteBuffer.wrap("data.bin@15".getBytes(StandardCharsets.UTF_8)));
      reader.reset();
      final var firstChunk = reader.next();
      assertThat(firstChunk.getOffset()).isZero();
      assertThat(firstChunk.getChunkName()).isEqualTo("data.bin@0");
    }
  }

  @Test
  @DisplayName("Perf-R1: BusinessMetaManager 复用 JournalReader 并按 ASQN_IGNORE 跳过普通应用条目")
  void businessMetaManagerReusesReaderAndSkipsApplicationEntries() throws Exception {
    final var registry = new SimpleMeterRegistry();
    try (final var store = BusinessMetaStore.open(tempDir.toFile(), "bm");
        final var log =
            RaftLog.builder(registry)
                .withDirectory(tempDir.toFile())
                .withName("bm-log")
                .withMetaStore(new InMemory())
                .build();
        final var manager = new BusinessMetaManager(store)) {
      log.append(new RaftLogEntry(1L, new BusinessMetaEntry(Map.of("k", "v1"))));
      final var buf = new UnsafeBuffer("app".getBytes(StandardCharsets.UTF_8));
      log.append(new RaftLogEntry(1L, new SerializedApplicationEntry(1L, 1L, buf)));
      manager.applyCommitted(log, 1L);
      assertThat(manager.current().entries().get("k")).isEqualTo("v1");

      manager.applyCommitted(log, 2L);
      log.append(new RaftLogEntry(1L, new BusinessMetaEntry(Map.of("k", "v2"))));
      manager.applyCommitted(log, 3L);
      assertThat(manager.current().entries().get("k")).isEqualTo("v2");
      assertThat(manager.current().appliedIndex()).isEqualTo(3L);
    } finally {
      registry.close();
    }
  }
}
