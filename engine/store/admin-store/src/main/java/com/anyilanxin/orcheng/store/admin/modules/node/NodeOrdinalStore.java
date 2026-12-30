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
package com.anyilanxin.orcheng.store.admin.modules.node;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalRecord;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.node.entity.NodeOrdinalEntity;
import com.anyilanxin.orcheng.store.admin.modules.node.entity.NodeOrdinalMetaEntity;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 节点序号域：node_ordinal_meta 单行 + node_ordinal 行集（position 列保 sources 数组序）。
 *
 * <p>save/update 整体重写行集（带 position）；applied 单行 upsert（保留既有 position，未知成员以 -1 占位，待下次整写校正）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class NodeOrdinalStore {
  private static final String SELECT_META =
      "SELECT version, create_time, update_time, max_node_ordinal FROM node_ordinal_meta WHERE id = 1";
  private static final String UPSERT_META =
      "INSERT INTO node_ordinal_meta(id, version, create_time, update_time, max_node_ordinal) "
          + "VALUES(1, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version, "
          + "create_time = excluded.create_time, update_time = excluded.update_time, "
          + "max_node_ordinal = excluded.max_node_ordinal";

  private static final String DELETE_ORDINALS = "DELETE FROM node_ordinal";
  private static final String INSERT_ORDINAL =
      "INSERT INTO node_ordinal(member_id, node_ordinal, position) VALUES(?, ?, ?)";
  private static final String UPSERT_ORDINAL =
      "INSERT INTO node_ordinal(member_id, node_ordinal, position) VALUES(?, ?, -1) "
          + "ON CONFLICT(member_id) DO UPDATE SET node_ordinal = excluded.node_ordinal";
  private static final String SELECT_BY_MEMBER =
      "SELECT member_id, node_ordinal, position FROM node_ordinal WHERE member_id = ?";
  private static final String SELECT_ALL_BY_MEMBER =
      "SELECT member_id, node_ordinal, position FROM node_ordinal ORDER BY member_id";
  private static final String SELECT_ALL_BY_POSITION =
      "SELECT member_id, node_ordinal, position FROM node_ordinal ORDER BY position, member_id";

  private final JdbcTemplate jdbc;

  public NodeOrdinalStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
  }

  /** 元数据整写：单行 + sources 行集整体重写（position 保数组序）。 */
  public void save(final NodeOrdinalMetaRecord record) {
    // 幂等保护：已存在节点序号元数据时拒绝 save() 清空既有成员序号台账
    if (getNodeOrdinalMeta() != null) {
      return;
    }
    update(record);
  }

  public void update(final NodeOrdinalMetaRecord record) {
    final var meta = new NodeOrdinalMetaEntity();
    meta.setVersion(record.getVersion());
    meta.setCreateTime(record.getCreateTime());
    meta.setUpdateTime(record.getUpdateTime());
    meta.setMaxNodeOrdinal(record.getMaxNodeOrdinal());
    jdbc.update(
        UPSERT_META,
        meta.getVersion(),
        meta.getCreateTime(),
        meta.getUpdateTime(),
        meta.getMaxNodeOrdinal());
    jdbc.update(DELETE_ORDINALS);
    int position = 0;
    for (final NodeOrdinalRecord ordinal : record.nodeOrdinals()) {
      final var entity = new NodeOrdinalEntity();
      entity.setMemberId(ordinal.getMemberId());
      entity.setNodeOrdinal(ordinal.getNodeOrdinal());
      entity.setPosition(position++);
      jdbc.update(
          INSERT_ORDINAL, entity.getMemberId(), entity.getNodeOrdinal(), entity.getPosition());
    }
  }

  /** 单成员序号落账（保留既有 position；未随元数据整写的成员以 -1 占位）。 */
  public void applied(final NodeOrdinalRecord record) {
    jdbc.update(UPSERT_ORDINAL, record.getMemberId(), record.getNodeOrdinal());
  }

  public NodeOrdinalRecord getNodeOrdinal(final String memberId) {
    final var entities = jdbc.query(SELECT_BY_MEMBER, NodeOrdinalStore::mapRow, memberId);
    return entities.isEmpty() ? null : toRecord(entities.getFirst());
  }

  /** 全量成员序号（按 memberId 升序，对齐原列族键序遍历）。 */
  public List<NodeOrdinalRecord> getNodeOrdinals() {
    return jdbc.query(SELECT_ALL_BY_MEMBER, NodeOrdinalStore::mapRow).stream()
        .map(NodeOrdinalStore::toRecord)
        .toList();
  }

  public NodeOrdinalMetaRecord getNodeOrdinalMeta() {
    final var metas = jdbc.query(SELECT_META, NodeOrdinalStore::mapMetaRow);
    if (metas.isEmpty()) {
      return null;
    }
    final NodeOrdinalMetaEntity meta = metas.getFirst();
    final var record =
        new NodeOrdinalMetaRecord()
            .setVersion(meta.getVersion())
            .setCreateTime(meta.getCreateTime())
            .setUpdateTime(meta.getUpdateTime())
            .setMaxNodeOrdinal(meta.getMaxNodeOrdinal());
    for (final NodeOrdinalEntity entity :
        jdbc.query(SELECT_ALL_BY_POSITION, NodeOrdinalStore::mapRow)) {
      record
          .nodeOrdinals()
          .add()
          .setMemberId(entity.getMemberId())
          .setNodeOrdinal(entity.getNodeOrdinal());
    }
    return record;
  }

  private static NodeOrdinalEntity mapRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new NodeOrdinalEntity();
    entity.setMemberId(rs.getString("member_id"));
    entity.setNodeOrdinal(rs.getInt("node_ordinal"));
    entity.setPosition(rs.getInt("position"));
    return entity;
  }

  private static NodeOrdinalMetaEntity mapMetaRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new NodeOrdinalMetaEntity();
    entity.setVersion(rs.getInt("version"));
    entity.setCreateTime(rs.getLong("create_time"));
    entity.setUpdateTime(rs.getLong("update_time"));
    entity.setMaxNodeOrdinal(rs.getInt("max_node_ordinal"));
    return entity;
  }

  private static NodeOrdinalRecord toRecord(final NodeOrdinalEntity entity) {
    return new NodeOrdinalRecord()
        .setMemberId(entity.getMemberId())
        .setNodeOrdinal(entity.getNodeOrdinal());
  }
}
