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

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * admin 分区 SQLite 库的表结构契约（与 design-docs/admin-sqlite-store.md §3.2 完整表契约一一对应，改表两处同步）。
 *
 * <p>每个 Record 类型一张主表（admin/business 同概念不合表）；枚举存 TEXT 名字；布尔存 INTEGER 0/1；嵌套集合一律子表带 position
 * 保序；PLAN_DATA 是唯一 BLOB 列（分区下发 wire 载荷透传）。全部幂等建表，开库执行一次。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class SqliteSchema {
  private SqliteSchema() {}

  /** 库文件名（位于分区 runtime 目录内）。 */
  static final String DB_FILE_NAME = "admin-store.db";

  /** 建表语句（顺序：内部簿记 → 共享值对象子表 → admin 域 → business 域 → 延迟调度 → 序号/shard 治理）。 */
  private static final String[] DDL = {
    // ---- 内部簿记 ----
    """
    CREATE TABLE IF NOT EXISTS process_position (
        id            INTEGER PRIMARY KEY CHECK (id = 1),
        last_position INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS next_id (
        entity_type TEXT PRIMARY KEY,
        next_id     INTEGER NOT NULL
    )\
    """,
    // ---- 共享值对象子表：分区信息（挂各 owner 名下） ----
    """
    CREATE TABLE IF NOT EXISTS partition_info_meta (
        owner_kind        TEXT NOT NULL,
        owner_id          INTEGER NOT NULL,
        scope             TEXT NOT NULL,
        position          INTEGER NOT NULL,
        partition_group   TEXT NOT NULL,
        partition_id      INTEGER NOT NULL,
        target_priority   INTEGER NOT NULL,
        primary_member_id TEXT NOT NULL,
        PRIMARY KEY (owner_kind, owner_id, scope, partition_group, partition_id)
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS partition_member_meta (
        owner_kind      TEXT NOT NULL,
        owner_id        INTEGER NOT NULL,
        scope           TEXT NOT NULL,
        partition_group TEXT NOT NULL,
        partition_id    INTEGER NOT NULL,
        position        INTEGER NOT NULL,
        member_id       TEXT NOT NULL,
        priority        INTEGER NOT NULL,
        PRIMARY KEY (owner_kind, owner_id, scope, partition_group, partition_id, position)
    )\
    """,
    // ---- admin 域 ----
    """
    CREATE TABLE IF NOT EXISTS admin_cluster_meta (
        id                         INTEGER PRIMARY KEY CHECK (id = 1),
        version                    INTEGER NOT NULL,
        replication_factor         INTEGER NOT NULL,
        current_replication_factor INTEGER NOT NULL,
        create_time                INTEGER NOT NULL,
        update_time                INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS admin_dispatch_plan (
        id                         INTEGER PRIMARY KEY CHECK (id = 1),
        dispatch_plan_id           INTEGER NOT NULL,
        dispatch_plan_type         TEXT NOT NULL,
        apply_plan                 INTEGER NOT NULL,
        dispatch_state             TEXT NOT NULL,
        expect_replication_factor  INTEGER NOT NULL,
        initialize              INTEGER NOT NULL,
        old_replication_factor     INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS admin_dispatch_plan_execution (
        dispatch_plan_execution_id  INTEGER PRIMARY KEY,
        dispatch_plan_id            INTEGER NOT NULL,
        execution_order             INTEGER NOT NULL,
        plan_data                   BLOB NOT NULL,
        dispatch_start_time         INTEGER NOT NULL,
        dispatch_end_time           INTEGER NOT NULL,
        dispatch_execution_state    TEXT NOT NULL,
        dispatch_message            TEXT NOT NULL,
        dispatch_member_id          TEXT NOT NULL,
        due_date                    INTEGER NOT NULL,
        partition_type              TEXT NOT NULL,
        execution_type              TEXT NOT NULL,
        execution_member_id         TEXT NOT NULL
    )\
    """,
    // admin 计划内嵌执行数组快照（计划写入时的数组原样，独立于执行数据行的时间线——getNext 按此序扫 WAIT）
    """
    CREATE TABLE IF NOT EXISTS admin_plan_execution_snapshot (
        dispatch_plan_id            INTEGER NOT NULL,
        plan_position               INTEGER NOT NULL,
        dispatch_plan_execution_id  INTEGER NOT NULL,
        execution_order             INTEGER NOT NULL,
        plan_data                   BLOB NOT NULL,
        dispatch_start_time         INTEGER NOT NULL,
        dispatch_end_time           INTEGER NOT NULL,
        dispatch_execution_state    TEXT NOT NULL,
        dispatch_message            TEXT NOT NULL,
        dispatch_member_id          TEXT NOT NULL,
        due_date                    INTEGER NOT NULL,
        partition_type              TEXT NOT NULL,
        execution_type              TEXT NOT NULL,
        execution_member_id         TEXT NOT NULL,
        PRIMARY KEY (dispatch_plan_id, plan_position)
    )\
    """,
    // ---- business 域 ----
    """
    CREATE TABLE IF NOT EXISTS business_cluster_meta (
        id                         INTEGER PRIMARY KEY CHECK (id = 1),
        version                    INTEGER NOT NULL,
        replication_factor         INTEGER NOT NULL,
        current_replication_factor INTEGER NOT NULL,
        create_time                INTEGER NOT NULL,
        update_time                INTEGER NOT NULL,
        current_partition_count    INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS business_dispatch_plan (
        dispatch_plan_id          INTEGER PRIMARY KEY,
        dispatch_plan_type        TEXT NOT NULL,
        apply_plan                INTEGER NOT NULL,
        dispatch_state            TEXT NOT NULL,
        expect_partitions_count   INTEGER NOT NULL,
        initialize             INTEGER NOT NULL,
        expect_replication_factor INTEGER NOT NULL,
        old_partitions_count      INTEGER NOT NULL,
        old_replication_factor    INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS business_dispatch_plan_execution (
        dispatch_plan_id            INTEGER NOT NULL,
        dispatch_plan_execution_id  INTEGER NOT NULL,
        in_order                    INTEGER NOT NULL,
        execution_order             INTEGER NOT NULL,
        plan_data                   BLOB NOT NULL,
        dispatch_start_time         INTEGER NOT NULL,
        dispatch_end_time           INTEGER NOT NULL,
        dispatch_execution_state    TEXT NOT NULL,
        dispatch_message            TEXT NOT NULL,
        dispatch_member_id          TEXT NOT NULL,
        due_date                    INTEGER NOT NULL,
        partition_type              TEXT NOT NULL,
        execution_type              TEXT NOT NULL,
        execution_member_id         TEXT NOT NULL,
        dispatch_plan_type          TEXT NOT NULL,
        dispatch_remaining          INTEGER NOT NULL,
        PRIMARY KEY (dispatch_plan_id, dispatch_plan_execution_id)
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS business_dispatch_plan_last (
        id               INTEGER PRIMARY KEY CHECK (id = 1),
        dispatch_plan_id INTEGER NOT NULL
    )\
    """,
    // ---- 延迟调度 ----
    """
    CREATE TABLE IF NOT EXISTS delayed_record (
        delayed_id                  INTEGER PRIMARY KEY,
        partition_type              TEXT NOT NULL,
        due_date                    INTEGER NOT NULL,
        delayed_type                TEXT NOT NULL,
        dispatch_plan_id            INTEGER NOT NULL,
        dispatch_plan_execution_id  INTEGER NOT NULL
    )\
    """,
    // ---- 节点序号 / 分区 shard 治理 ----
    """
    CREATE TABLE IF NOT EXISTS node_ordinal_meta (
        id                 INTEGER PRIMARY KEY CHECK (id = 1),
        version            INTEGER NOT NULL,
        create_time        INTEGER NOT NULL,
        update_time        INTEGER NOT NULL,
        max_node_ordinal INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS node_ordinal (
        member_id    TEXT PRIMARY KEY,
        node_ordinal INTEGER NOT NULL,
        position     INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS partition_shard_meta (
        id                       INTEGER PRIMARY KEY CHECK (id = 1),
        version                  INTEGER NOT NULL,
        create_time              INTEGER NOT NULL,
        update_time              INTEGER NOT NULL,
        max_partition_shard_id  INTEGER NOT NULL
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS partition_shard (
        partition_group        TEXT NOT NULL,
        partition_id           INTEGER NOT NULL,
        shard_id               INTEGER NOT NULL,
        source_partition_group TEXT NOT NULL,
        source_partition_id    INTEGER NOT NULL,
        position               INTEGER NOT NULL,
        PRIMARY KEY (partition_group, partition_id)
    )\
    """,
    """
    CREATE TABLE IF NOT EXISTS partition_shard_proxied (
        partition_group   TEXT NOT NULL,
        partition_id      INTEGER NOT NULL,
        shard_id          INTEGER NOT NULL,
        position          INTEGER NOT NULL,
        proxied_shard_id  INTEGER NOT NULL,
        PRIMARY KEY (partition_group, partition_id, shard_id, position)
    )\
    """,
  };

  /** 索引语句（按真实查询路径建：执行顺序、到期扫描、状态过滤、shard 反查）。 */
  private static final String[] INDEX_DDL = {
    "CREATE INDEX IF NOT EXISTS idx_biz_exec_order ON business_dispatch_plan_execution(dispatch_plan_id, execution_order)",
    "CREATE INDEX IF NOT EXISTS idx_biz_exec_due ON business_dispatch_plan_execution(due_date)",
    "CREATE INDEX IF NOT EXISTS idx_biz_exec_state_due ON business_dispatch_plan_execution(dispatch_execution_state, due_date)",
    "CREATE INDEX IF NOT EXISTS idx_delayed_due ON delayed_record(due_date)",
    "CREATE INDEX IF NOT EXISTS idx_shard_lookup ON partition_shard(shard_id)",
  };

  /** 在给定模板上执行全部建表与建索引语句（须在事务内调用）。 */
  static void apply(final JdbcTemplate jdbc) {
    for (final var ddl : DDL) {
      jdbc.execute(ddl);
    }
    for (final var ddl : INDEX_DDL) {
      jdbc.execute(ddl);
    }
  }
}
