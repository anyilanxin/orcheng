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

import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.delayed.DelayedStore;
import com.anyilanxin.orcheng.store.admin.modules.key.KeyStore;
import com.anyilanxin.orcheng.store.admin.modules.node.NodeOrdinalStore;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionShardStore;
import com.anyilanxin.orcheng.store.admin.modules.position.PositionStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * admin 分区的 SQLite 状态库：Raft 日志重放的物化视图，全具体类、无存储抽象层。
 *
 * <p>生命周期跟随分区角色迁移：每次开库在 runtime 目录新建/续用单文件库，关库即弃。事务为单连接引用计数模型——嵌套调用复用同一事务， 最外层正常结束提交、异常回滚；所有读写都必须经由
 * {@link #runInTransaction} / {@link #callInTransaction} 进入事务， 不允许裸语句（避免游离快照，保证后续 VACUUM INTO
 * 快照可在事务外执行）。
 *
 * <p>子域访问器沿用原仓储接口的方法名（adminRepository/businessRepository/...），消费面仅换类型不改调用。
 *
 * <p>确定性纪律：显式主键、禁 rowid 顺序依赖、禁 CURRENT_TIMESTAMP/random()/自增默认——时间一律取 Record 逻辑时间。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class SqliteAdminStore implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(SqliteAdminStore.class);

  private final Connection connection;
  private final JdbcTemplate jdbc;
  private int transactionDepth;

  private final AdminDomainStore storeAdmin;
  private final BusinessStore storeBusiness;
  private final DelayedStore storeDelayed;
  private final KeyStore storeKey;
  private final PositionStore storePosition;
  private final NodeOrdinalStore storeNodeOrdinal;
  private final PartitionShardStore storePartitionShard;
  private final AdminStoreAppliers appliers;

  SqliteAdminStore(final Connection connection) {
    this.connection = connection;
    final var dataSource = new SingleConnectionDataSource(connection, true);
    jdbc = new JdbcTemplate(dataSource);
    storeAdmin = new AdminDomainStore(this);
    storeBusiness = new BusinessStore(this);
    storeDelayed = new DelayedStore(this);
    storeKey = new KeyStore(this);
    storePosition = new PositionStore(this);
    storeNodeOrdinal = new NodeOrdinalStore(this);
    storePartitionShard = new PartitionShardStore(this);
    appliers = new AdminStoreAppliers(this);
  }

  /**
   * 打开（或续用）指定目录下的状态库：应用 PRAGMA、关自动提交、幂等建表。
   *
   * @param directory 分区 runtime 目录
   * @return 已就绪的状态库实例
   * @throws IllegalStateException 打开或初始化失败（含 WAL 不可用等环境问题）
   */
  public static SqliteAdminStore open(final Path directory) {
    Connection connection = null;
    try {
      Files.createDirectories(directory);
      final var databaseFile = directory.resolve(SqliteSchema.DB_FILE_NAME);
      connection = DriverManager.getConnection("jdbc:sqlite:" + databaseFile.toAbsolutePath());
      final var store = new SqliteAdminStore(connection);
      store.applyPragmas();
      connection.setAutoCommit(false);
      store.runInTransaction(() -> SqliteSchema.apply(store.jdbc));
      LOG.debug("Opened admin store at '{}'.", databaseFile.toAbsolutePath());
      return store;
    } catch (final SQLException | IOException | RuntimeException e) {
      if (connection != null) {
        try {
          connection.close();
        } catch (final SQLException closeError) {
          e.addSuppressed(closeError);
        }
      }
      throw new IllegalStateException(
          "Failed to open admin store at " + directory.toAbsolutePath(), e);
    }
  }

  /** Raft 镜像拍摄：在事务外以独立连接对 runtime 库做 VACUUM INTO，产出单文件一致性副本。 */
  public void snapshotInto(final Path targetDatabaseFile) throws SQLException {
    final String literal = targetDatabaseFile.toAbsolutePath().toString().replace("'", "''");
    try (final var snapshotConnection = DriverManager.getConnection(connectionUrl())) {
      snapshotConnection.setAutoCommit(true);
      try (final var statement = snapshotConnection.createStatement()) {
        statement.execute("VACUUM INTO '" + literal + "'");
      }
    }
  }

  private String connectionUrl() throws SQLException {
    return connection.getMetaData().getURL();
  }

  /** 在事务中执行操作：嵌套复用同一事务，最外层正常结束提交、异常回滚并原样抛出；transactionDepth 仅在 finally 递减一次。 */
  public void runInTransaction(final Runnable operation) {
    transactionDepth++;
    final boolean outermost = transactionDepth == 1;
    boolean commitNeeded = false;
    try {
      operation.run();
      commitNeeded = outermost;
    } catch (final Throwable error) {
      if (outermost) {
        rollback();
      }
      throw error;
    } finally {
      transactionDepth--;
    }
    if (commitNeeded) {
      try {
        commit();
      } catch (final Throwable commitError) {
        rollback();
        throw commitError;
      }
    }
  }

  /** 同包测试可见：当前嵌套事务深度。 */
  int transactionDepth() {
    return transactionDepth;
  }

  /** {@link #runInTransaction(Runnable)} 的带返回值变体。 */
  @SuppressWarnings("unchecked")
  public <T> T callInTransaction(final Supplier<T> operation) {
    final var holder = new Object[1];
    runInTransaction(() -> holder[0] = operation.get());
    return (T) holder[0];
  }

  /** 内部 JDBC 模板（同包可见，供领域方法与测试使用；外部一律走事务入口）。 */
  public JdbcTemplate jdbc() {
    return jdbc;
  }

  /** applier 注册表（日志重放时 Record → 领域方法分派）。 */
  public AdminStoreAppliers getAppliers() {
    return appliers;
  }

  /** admin 域（调度计划/执行明细/集群元数据）。 */
  public AdminDomainStore adminRepository() {
    return storeAdmin;
  }

  /** 业务域（业务面调度计划/执行明细/集群元数据）。 */
  public BusinessStore businessRepository() {
    return storeBusiness;
  }

  /** 延迟调度域。 */
  public DelayedStore delayedRepository() {
    return storeDelayed;
  }

  /** key 生成域。 */
  public KeyStore keyRepository() {
    return storeKey;
  }

  /** 位置水位域。 */
  public PositionStore positionRepository() {
    return storePosition;
  }

  /** 节点序号域。 */
  public NodeOrdinalStore nodeOrdinalRepository() {
    return storeNodeOrdinal;
  }

  /** 分区 shard 治理域。 */
  public PartitionShardStore partitionShardRepository() {
    return storePartitionShard;
  }

  private void applyPragmas() throws SQLException {
    // journal_mode 必须在事务外设置且要核对生效（个别文件系统不支持 WAL）
    final String journalMode;
    try (final var statement = connection.createStatement();
        final ResultSet result = statement.executeQuery("PRAGMA journal_mode=WAL")) {
      journalMode = result.next() ? result.getString(1) : null;
    }
    if (!"wal".equalsIgnoreCase(journalMode)) {
      throw new SQLException("WAL journal mode unavailable, got: " + journalMode);
    }
    try (final var statement = connection.createStatement()) {
      statement.execute("PRAGMA synchronous=NORMAL");
      statement.execute("PRAGMA foreign_keys=OFF");
    }
  }

  private void commit() {
    try {
      connection.commit();
    } catch (final SQLException e) {
      throw new IllegalStateException("Failed to commit admin store transaction", e);
    }
  }

  private void rollback() {
    try {
      connection.rollback();
    } catch (final SQLException e) {
      LOG.error("Failed to rollback admin store transaction", e);
    }
  }

  @Override
  public void close() {
    try {
      connection.close();
    } catch (final SQLException e) {
      LOG.error("Failed to close admin store", e);
    }
  }
}
