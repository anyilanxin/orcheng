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
package com.anyilanxin.orcheng.store.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * P0 骨架冒烟：开库 PRAGMA 生效、引用计数嵌套事务单次提交、最外层异常整体回滚、重开续用。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class SqliteAdminStoreTest {
  private static final String COUNT_NEXT_ID = "SELECT COUNT(*) FROM next_id";

  @TempDir Path directory;

  @Test
  void openAppliesWalJournalMode() {
    try (var store = SqliteAdminStore.open(directory)) {
      final var mode =
          store.callInTransaction(() -> store.jdbc().queryForObject("PRAGMA journal_mode", String.class));
      assertThat(mode).isEqualToIgnoringCase("wal");
    }
  }

  @Test
  void nestedTransactionCommitsOnceAndPersists() {
    try (var store = SqliteAdminStore.open(directory)) {
      store.runInTransaction(
          () ->
              store.runInTransaction(
                  () -> store.jdbc().update("INSERT INTO next_id(entity_type, next_id) VALUES(?, ?)", "plan", 1L)));
      final var inSession = store.callInTransaction(() -> store.jdbc().queryForObject(COUNT_NEXT_ID, Long.class));
      assertThat(inSession).isEqualTo(1L);
    }
    // 重开后数据仍在（提交真实落盘，而非游离在未提交事务里）
    try (var reopened = SqliteAdminStore.open(directory)) {
      final var persisted = reopened.callInTransaction(() -> reopened.jdbc().queryForObject(COUNT_NEXT_ID, Long.class));
      assertThat(persisted).isEqualTo(1L);
    }
  }

  @Test
  void outermostFailureRollsBackAll() {
    try (var store = SqliteAdminStore.open(directory)) {
      assertThatThrownBy(
              () ->
                  store.runInTransaction(
                      () -> {
                        store.jdbc().update("INSERT INTO next_id(entity_type, next_id) VALUES(?, ?)", "plan", 1L);
                        // 嵌套层正常结束不应提交；外层异常必须整体回滚
                        store.runInTransaction(
                            () -> store.jdbc().update("INSERT INTO next_id(entity_type, next_id) VALUES(?, ?)", "key", 2L));
                        throw new IllegalStateException("boom");
                      }))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("boom");
      final var afterRollback = store.callInTransaction(() -> store.jdbc().queryForObject(COUNT_NEXT_ID, Long.class));
      assertThat(afterRollback).isEqualTo(0L);
    }
  }

  @Test
  void reopenKeepsSchemaIdempotent() {
    try (var store = SqliteAdminStore.open(directory)) {
      store.runInTransaction(
          () -> store.jdbc().update("INSERT INTO process_position(id, last_position) VALUES(1, ?)", 42L));
    }
    // 二次开库重复执行 DDL，幂等且数据仍在
    try (var reopened = SqliteAdminStore.open(directory)) {
      final var position =
          reopened.callInTransaction(
              () -> reopened.jdbc().queryForObject("SELECT last_position FROM process_position WHERE id = 1", Long.class));
      assertThat(position).isEqualTo(42L);
    }
  }

  @Test
  void commitFailureRollsBackKeepsDepthZeroAndAllowsSubsequentCommit() throws Exception {
    final var dbFile = directory.resolve(SqliteSchema.DB_FILE_NAME);
    final var realConn =
        java.sql.DriverManager.getConnection("jdbc:sqlite:" + dbFile.toAbsolutePath());
    final var failNextCommit = new java.util.concurrent.atomic.AtomicBoolean(true);
    final var rollbackCount = new java.util.concurrent.atomic.AtomicInteger();
    final var proxyConn =
        (java.sql.Connection)
            java.lang.reflect.Proxy.newProxyInstance(
                java.sql.Connection.class.getClassLoader(),
                new Class<?>[] {java.sql.Connection.class},
                (proxy, method, args) -> {
                  if ("commit".equals(method.getName()) && failNextCommit.getAndSet(false)) {
                    throw new java.sql.SQLException("simulated SQLITE_BUSY on commit");
                  }
                  if ("rollback".equals(method.getName())) {
                    rollbackCount.incrementAndGet();
                  }
                  try {
                    return method.invoke(realConn, args);
                  } catch (final java.lang.reflect.InvocationTargetException e) {
                    throw e.getCause();
                  }
                });

    try (var store = new SqliteAdminStore(proxyConn)) {
      realConn.setAutoCommit(false);
      SqliteSchema.apply(store.jdbc());
      realConn.commit();

      assertThatThrownBy(
              () ->
                  store.runInTransaction(
                      () ->
                          store
                              .jdbc()
                              .update(
                                  "INSERT INTO next_id(entity_type, next_id) VALUES(?, ?)",
                                  "fail",
                                  1L)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("commit");

      assertThat(rollbackCount.get()).isEqualTo(1);
      assertThat(store.transactionDepth()).isEqualTo(0);

      // 后续正常事务必须能提交并持久化
      store.runInTransaction(
          () ->
              store
                  .jdbc()
                  .update("INSERT INTO next_id(entity_type, next_id) VALUES(?, ?)", "ok", 2L));
      assertThat(store.transactionDepth()).isEqualTo(0);
    }

    try (var reopened = SqliteAdminStore.open(directory)) {
      final var count =
          reopened.callInTransaction(
              () -> reopened.jdbc().queryForObject(COUNT_NEXT_ID, Long.class));
      assertThat(count).isEqualTo(1L);
    }
  }

  @Test
  void concurrentReaderNeverSeesRolledBackDelayedRowsAndSnapshotSucceeds() throws Exception {
    try (var store = SqliteAdminStore.open(directory)) {
      final var delayed = store.delayedRepository();
      final var dirtySeen = new java.util.concurrent.atomic.AtomicBoolean(false);
      final var errors = new java.util.concurrent.CopyOnWriteArrayList<Throwable>();
      final var stop = new java.util.concurrent.atomic.AtomicBoolean(false);

      final Thread reader =
          new Thread(
              () -> {
                while (!stop.get()) {
                  try {
                    delayed.processDelayBefore(
                        Long.MAX_VALUE,
                        record -> {
                          dirtySeen.set(true);
                          return true;
                        });
                  } catch (final Throwable t) {
                    errors.add(t);
                  }
                }
              });
      reader.start();

      final var snapshotFile = directory.resolve("snapshot.db");
      for (int i = 0; i < 40; i++) {
        final long id = i + 1L;
        try {
          store.runInTransaction(
              () -> {
                final var record =
                    new com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed
                            .DelayedRecord()
                        .setDelayedId(id)
                        .setPartitionType(
                            com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType
                                .ADMIN)
                        .setDueDate(10L)
                        .setDelayedType(
                            com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType
                                .ADMIN_PLAN)
                        .setDispatchPlanId(1L)
                        .setDispatchPlanExecutionId(1L);
                delayed.save(id, record);
                throw new RuntimeException("rollback-dirty-row");
              });
        } catch (final RuntimeException expected) {
          // 预期回滚
        }
        if (i == 20) {
          store.snapshotInto(snapshotFile);
        }
      }
      stop.set(true);
      reader.join(5_000);

      assertThat(errors).isEmpty();
      assertThat(dirtySeen.get()).isFalse();
      assertThat(snapshotFile).exists();
    }
  }
}
