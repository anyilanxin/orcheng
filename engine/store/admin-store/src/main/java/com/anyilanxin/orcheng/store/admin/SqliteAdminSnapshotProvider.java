/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.store.admin;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.PROCESS_POSITION;
import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.SNAPSHOT_TIME;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartition;
import com.anyilanxin.orcheng.cluster.raft.snapshot.PersistedSnapshot;
import com.anyilanxin.orcheng.cluster.raft.snapshot.SnapshotStore;
import com.anyilanxin.orcheng.cluster.raft.snapshot.constructable.RaftSnapshotProvider;
import com.anyilanxin.orcheng.utils.FileUtil;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 管理分区的 SQLite 快照提供者：{@code VACUUM INTO} 单文件拍摄；恢复=快照库文件复制进 runtime 目录后重放日志尾。
 *
 * <p>runtime 目录沿用可弃置模型：recover 先删树，close 亦删树；跨节点快照校验和由快照框架的逐文件 CRC32 路径覆盖（单文件 .db）。
 *
 * <p>不存在跨分区镜像合并（不实现 {@link RaftSnapshotProvider#mergeSnapshot}，接口默认实现显式拒绝）：admin raft 恒为单分区 raft
 * 组，可做的只有副本数增减（如 4 副本改 3，删的是某节点上的本分区副本，走 Raft 重配置）与节点均衡，均不产生分区数据迁移——合并通道（分区数收缩时源分区数据并入保留分区）架构上不可达。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public class SqliteAdminSnapshotProvider implements RaftSnapshotProvider<SqliteAdminStore> {
  private static final Logger LOG = LoggerFactory.getLogger("orcheng.cluster.admin");

  private final ConcurrencyControl concurrencyControl;
  private SqliteAdminStore store;
  private Supplier<Long> processPositionSupplier = () -> -1L;
  private final TimerClock timerClock;
  private Path partitionDirectory;
  private Path runtimeDirectory;
  private SnapshotStore snapshotStore;
  private RaftPartition partition;

  public SqliteAdminSnapshotProvider(
      final ConcurrencyControl concurrencyControl, final TimerClock timerClock) {
    this.timerClock = timerClock;
    this.concurrencyControl = concurrencyControl;
  }

  public void setProcessPositionSupplier(final Supplier<Long> processPositionSupplier) {
    this.processPositionSupplier = processPositionSupplier;
  }

  @Override
  public long getCompactionFloorPosition() {
    final long processed = processPositionSupplier.get();
    return processed < 0L ? 0L : processed;
  }

  @Override
  public Map<String, Object> takeSnapshot(final Path snapshotDirectory) {
    if (store == null) {
      throw new IllegalStateException("Cannot take admin snapshot: admin store is not open");
    }
    try {
      FileUtil.deleteTreeIfExists(snapshotDirectory);
    } catch (final Exception e) {
      LOG.debug("Failed to delete snapshot directory when taking snapshot", e);
    }
    // 线性化顺序：先读快照前下界水位，再拍 VACUUM INTO（确保元数据 PROCESS_POSITION 不超前于快照内容）
    final long processPosition = processPositionSupplier.get();
    try {
      Files.createDirectories(snapshotDirectory);
      store.snapshotInto(snapshotDirectory.resolve(SqliteSchema.DB_FILE_NAME));
    } catch (final Exception e) {
      throw new IllegalStateException("Failed to take admin snapshot into " + snapshotDirectory, e);
    }
    return Map.of(PROCESS_POSITION, processPosition, SNAPSHOT_TIME, timerClock.millis());
  }

  @Override
  public void setPartitionDirectory(final Path partitionDirectory) {
    this.partitionDirectory = partitionDirectory;
  }

  @Override
  public Path getPartitionDirectory() {
    return partitionDirectory;
  }

  @Override
  public void setRuntimeDirectory(final Path runtimeDirectory) {
    this.runtimeDirectory = runtimeDirectory;
  }

  @Override
  public Path getRuntimeDirectory() {
    return runtimeDirectory;
  }

  @Override
  public void setSnapshotStore(final SnapshotStore snapshotStore) {
    this.snapshotStore = snapshotStore;
  }

  @Override
  public SnapshotStore getSnapshotStore() {
    return snapshotStore;
  }

  @Override
  public ActorFuture<SqliteAdminStore> recover() {
    final ActorFuture<SqliteAdminStore> future = concurrencyControl.createFuture();
    concurrencyControl.run(() -> recoverInternal(future));
    return future;
  }

  private void recoverInternal(final ActorFuture<SqliteAdminStore> future) {
    try {
      FileUtil.deleteTreeIfExists(runtimeDirectory);
      snapshotStore.getLatestSnapshot().ifPresent(this::recoverFromSnapshot);
    } catch (final Exception e) {
      future.completeExceptionally(
          new RuntimeException("Failed to recover admin store from snapshot.", e));
      return;
    }
    openStore(future);
  }

  private void recoverFromSnapshot(final PersistedSnapshot snapshot) {
    LOG.debug("Recovering state from available snapshot: {}", snapshot.getMetadata().snapshotId());
    try {
      Files.createDirectories(runtimeDirectory);
      Files.copy(
          snapshot.getPath().resolve(SqliteSchema.DB_FILE_NAME),
          runtimeDirectory.resolve(SqliteSchema.DB_FILE_NAME),
          StandardCopyOption.REPLACE_EXISTING);
    } catch (final Exception e) {
      throw new IllegalStateException(
          "Failed to recover from snapshot " + snapshot.getMetadata().snapshotId(), e);
    }
  }

  private void openStore(final ActorFuture<SqliteAdminStore> future) {
    try {
      if (store == null) {
        store = SqliteAdminStore.open(runtimeDirectory);
        LOG.debug("Opened admin store from '{}'.", runtimeDirectory);
      }
      future.complete(store);
    } catch (final Exception error) {
      future.completeExceptionally(new RuntimeException("Failed to open admin store", error));
    }
  }

  @Override
  public void close() {
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(() -> closeStoreInternal(future));
  }

  private void closeStoreInternal(final ActorFuture<Void> future) {
    try {
      if (store != null) {
        final var storeToClose = store;
        store = null;
        storeToClose.close();
        LOG.debug("Closed admin store from '{}'.", runtimeDirectory);
      }
      tryDeletingRuntimeDirectory();
      future.complete(null);
    } catch (final Exception e) {
      future.completeExceptionally(e);
    }
  }

  private void tryDeletingRuntimeDirectory() {
    try {
      FileUtil.deleteTreeIfExists(runtimeDirectory);
    } catch (final Exception e) {
      LOG.debug("Failed to delete runtime directory when closing", e);
    }
  }

  @Override
  public void setRaftPartition(final RaftPartition partition) {
    this.partition = partition;
  }
}
