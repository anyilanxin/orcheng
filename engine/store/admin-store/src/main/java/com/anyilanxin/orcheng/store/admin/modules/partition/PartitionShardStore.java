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
package com.anyilanxin.orcheng.store.admin.modules.partition;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.ADMIN_RAFT_GROUP;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionShardEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionShardMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionShardProxiedEntity;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 分区 shard 治理域：partition_shard_meta 单行 + partition_shard 行集（含 proxied 子行，position 列保 sources 数组序）。
 *
 * <p>transferred 合并目标分区代理集（去重追加保序）并删除源分区行；transferredRemove 移除已转移标识后整行重写。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class PartitionShardStore {
  private static final String SELECT_META =
      "SELECT version, create_time, update_time, max_partition_shard_id "
          + "FROM partition_shard_meta WHERE id = 1";
  private static final String UPSERT_META =
      "INSERT INTO partition_shard_meta(id, version, create_time, update_time, "
          + "max_partition_shard_id) VALUES(1, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
          + "version = excluded.version, create_time = excluded.create_time, "
          + "update_time = excluded.update_time, "
          + "max_partition_shard_id = excluded.max_partition_shard_id";

  private static final String SHARD_COLUMNS =
      "partition_group, partition_id, shard_id, source_partition_group, source_partition_id, position";
  private static final String DELETE_SHARDS = "DELETE FROM partition_shard";
  private static final String DELETE_PROXIED_ALL = "DELETE FROM partition_shard_proxied";
  private static final String DELETE_SHARD =
      "DELETE FROM partition_shard WHERE partition_group = ? AND partition_id = ?";
  private static final String DELETE_PROXIED =
      "DELETE FROM partition_shard_proxied WHERE partition_group = ? AND partition_id = ?";
  private static final String UPSERT_SHARD =
      "INSERT INTO partition_shard("
          + SHARD_COLUMNS
          + ") VALUES(?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(partition_group, partition_id) DO UPDATE SET "
          + "shard_id = excluded.shard_id, "
          + "source_partition_group = excluded.source_partition_group, "
          + "source_partition_id = excluded.source_partition_id, position = excluded.position";
  private static final String INSERT_PROXIED =
      "INSERT INTO partition_shard_proxied(partition_group, partition_id, shard_id, position, "
          + "proxied_shard_id) VALUES(?, ?, ?, ?, ?)";
  private static final String SELECT_SHARD_BY_KEY =
      "SELECT "
          + SHARD_COLUMNS
          + " FROM partition_shard WHERE partition_group = ? AND partition_id = ?";
  private static final String SELECT_SHARDS_BY_KEY =
      "SELECT "
          + SHARD_COLUMNS
          + " FROM partition_shard ORDER BY partition_group, partition_id, shard_id";
  private static final String SELECT_SHARDS_BY_POSITION =
      "SELECT "
          + SHARD_COLUMNS
          + " FROM partition_shard ORDER BY position, partition_group, partition_id";
  private static final String SELECT_POSITION =
      "SELECT position FROM partition_shard WHERE partition_group = ? AND partition_id = ?";
  private static final String SELECT_PROXIED =
      "SELECT partition_group, partition_id, shard_id, position, proxied_shard_id "
          + "FROM partition_shard_proxied WHERE partition_group = ? AND partition_id = ? ORDER BY position";

  private final JdbcTemplate jdbc;

  public PartitionShardStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
  }

  /** 元数据整写：单行 + sources 行集整体重写（position 保数组序，含 proxied 子行）。 */
  public void save(final PartitionShardMetaRecord record) {
    // 幂等保护：已存在分区分片元数据时拒绝 save() 清空既有分片台账
    if (getPartitionShardMeta() != null) {
      return;
    }
    update(record);
  }

  public void update(final PartitionShardMetaRecord record) {
    final var meta = new PartitionShardMetaEntity();
    meta.setVersion(record.getVersion());
    meta.setCreateTime(record.getCreateTime());
    meta.setUpdateTime(record.getUpdateTime());
    meta.setMaxPartitionShardId(record.getMaxPartitionShardId());
    jdbc.update(
        UPSERT_META,
        meta.getVersion(),
        meta.getCreateTime(),
        meta.getUpdateTime(),
        meta.getMaxPartitionShardId());
    jdbc.update(DELETE_PROXIED_ALL);
    jdbc.update(DELETE_SHARDS);
    int position = 0;
    for (final PartitionShardRecord shard : record.sources()) {
      writeShard(shard, position++);
    }
  }

  /** 单分区 shard 行落账（保留既有 position；未随元数据整写的行以 -1 占位）。 */
  public void applied(final PartitionShardRecord record) {
    final var positions =
        jdbc.queryForList(
            SELECT_POSITION, Integer.class, record.getPartitionGroup(), record.getPartitionId());
    writeShard(record, positions.isEmpty() ? -1 : positions.getFirst());
  }

  private void writeShard(final PartitionShardRecord record, final int position) {
    final var entity = new PartitionShardEntity();
    entity.setPartitionGroup(record.getPartitionGroup());
    entity.setPartitionId(record.getPartitionId());
    entity.setShardId(record.getShardId());
    entity.setSourcePartitionGroup(record.getSourcePartitionGroup());
    entity.setSourcePartitionId(record.getSourcePartitionId());
    entity.setPosition(position);
    jdbc.update(
        UPSERT_SHARD,
        entity.getPartitionGroup(),
        entity.getPartitionId(),
        entity.getShardId(),
        entity.getSourcePartitionGroup(),
        entity.getSourcePartitionId(),
        entity.getPosition());
    jdbc.update(DELETE_PROXIED, entity.getPartitionGroup(), entity.getPartitionId());
    int proxiedPosition = 0;
    for (final Integer proxiedShardId : record.getProxiedShardIds()) {
      final var proxied = new PartitionShardProxiedEntity();
      proxied.setPartitionGroup(entity.getPartitionGroup());
      proxied.setPartitionId(entity.getPartitionId());
      proxied.setShardId(entity.getShardId());
      proxied.setPosition(proxiedPosition++);
      proxied.setProxiedShardId(proxiedShardId);
      jdbc.update(
          INSERT_PROXIED,
          proxied.getPartitionGroup(),
          proxied.getPartitionId(),
          proxied.getShardId(),
          proxied.getPosition(),
          proxied.getProxiedShardId());
    }
  }

  /** 转移落账：目标分区合并代理分片标识（含被缩分区降格的自身 shardId；已持有的标识不重复追加保序）， 原分区行删除。执行期与 ack 期会各应用一次。 */
  public void transferred(final PartitionShardRecord record) {
    final var existing =
        queryShardEntities(
            SELECT_SHARD_BY_KEY, record.getPartitionGroup(), record.getPartitionId());
    if (!existing.isEmpty()) {
      final var stored = existing.getFirst();
      final List<Integer> merged = new ArrayList<>(proxiedIdsOf(stored));
      for (final Integer proxiedShardId : record.getProxiedShardIds()) {
        if (!merged.contains(proxiedShardId)) {
          merged.add(proxiedShardId);
        }
      }
      final var updated =
          new PartitionShardRecord()
              .setPartitionGroup(stored.getPartitionGroup())
              .setPartitionId(stored.getPartitionId())
              .setShardId(stored.getShardId())
              .setSourcePartitionGroup(stored.getSourcePartitionGroup())
              .setSourcePartitionId(stored.getSourcePartitionId());
      for (final Integer shardId : merged) {
        updated.proxiedShardIds().add().setValue(shardId);
      }
      applied(updated);
    }
    // 原分区删除分片标识符
    jdbc.update(DELETE_PROXIED, record.getSourcePartitionGroup(), record.getSourcePartitionId());
    jdbc.update(DELETE_SHARD, record.getSourcePartitionGroup(), record.getSourcePartitionId());
  }

  /** 移除目标分区已转移出去的代理标识后整行重写。 */
  public void transferredRemove(final PartitionShardRecord record) {
    final var stored = getPartitionShard(record.getPartitionGroup(), record.getPartitionId());
    if (stored == null) {
      return;
    }
    final var updated =
        new PartitionShardRecord()
            .setPartitionGroup(stored.getPartitionGroup())
            .setPartitionId(stored.getPartitionId())
            .setShardId(stored.getShardId())
            .setSourcePartitionGroup(stored.getSourcePartitionGroup())
            .setSourcePartitionId(stored.getSourcePartitionId());
    for (final Integer proxiedShardId : stored.getProxiedShardIds()) {
      if (proxiedShardId != record.getShardId()) {
        updated.proxiedShardIds().add().setValue(proxiedShardId);
      }
    }
    applied(updated);
  }

  public PartitionShardRecord getPartitionShard(
      final String partitionGroup, final int partitionId) {
    final var entities = queryShardEntities(SELECT_SHARD_BY_KEY, partitionGroup, partitionId);
    return entities.isEmpty()
        ? null
        : toRecord(entities.getFirst(), proxiedEntitiesOf(entities.getFirst()));
  }

  /** 全量分区 shard（按（group, partitionId, shardId）升序，对齐原复合键序遍历）。 */
  public List<PartitionShardRecord> getPartitionShards() {
    final List<PartitionShardRecord> result = new ArrayList<>();
    for (final PartitionShardEntity entity : queryShardEntities(SELECT_SHARDS_BY_KEY)) {
      result.add(toRecord(entity, proxiedEntitiesOf(entity)));
    }
    return result;
  }

  /** 持有代理分片的业务分区（排除 admin 组）。 */
  public List<PartitionShardRecord> getPartitionProxiedShards() {
    final List<PartitionShardRecord> result = new ArrayList<>();
    for (final PartitionShardRecord shard : getPartitionShards()) {
      if (!shard.getProxiedShardIds().isEmpty()
          && !ADMIN_RAFT_GROUP.equalsIgnoreCase(shard.getPartitionGroup())) {
        result.add(shard);
      }
    }
    return result;
  }

  public PartitionShardMetaRecord getPartitionShardMeta() {
    final var metas = jdbc.query(SELECT_META, PartitionShardStore::mapMetaRow);
    if (metas.isEmpty()) {
      return null;
    }
    final PartitionShardMetaEntity meta = metas.getFirst();
    final var record =
        new PartitionShardMetaRecord()
            .setVersion(meta.getVersion())
            .setCreateTime(meta.getCreateTime())
            .setUpdateTime(meta.getUpdateTime())
            .setMaxPartitionShardId(meta.getMaxPartitionShardId());
    for (final PartitionShardEntity entity :
        jdbc.query(SELECT_SHARDS_BY_POSITION, PartitionShardStore::mapShardRow)) {
      toRecord(entity, proxiedEntitiesOf(entity), record.sources().add());
    }
    return record;
  }

  // ---- 私有映射 ----

  private List<PartitionShardEntity> queryShardEntities(final String sql, final Object... args) {
    return jdbc.query(sql, PartitionShardStore::mapShardRow, args);
  }

  private List<PartitionShardRecord> queryShards(final String sql, final Object... args) {
    final List<PartitionShardRecord> records = new ArrayList<>();
    for (final PartitionShardEntity entity : queryShardEntities(sql, args)) {
      records.add(toRecord(entity, proxiedEntitiesOf(entity)));
    }
    return records;
  }

  private List<PartitionShardProxiedEntity> proxiedEntitiesOf(final PartitionShardEntity entity) {
    return jdbc.query(
        SELECT_PROXIED,
        PartitionShardStore::mapProxiedRow,
        entity.getPartitionGroup(),
        entity.getPartitionId());
  }

  private List<Integer> proxiedIdsOf(final PartitionShardEntity entity) {
    final List<Integer> ids = new ArrayList<>();
    for (final PartitionShardProxiedEntity proxied : proxiedEntitiesOf(entity)) {
      ids.add(proxied.getProxiedShardId());
    }
    return ids;
  }

  private static PartitionShardEntity mapShardRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new PartitionShardEntity();
    entity.setPartitionGroup(rs.getString("partition_group"));
    entity.setPartitionId(rs.getInt("partition_id"));
    entity.setShardId(rs.getInt("shard_id"));
    entity.setSourcePartitionGroup(rs.getString("source_partition_group"));
    entity.setSourcePartitionId(rs.getInt("source_partition_id"));
    entity.setPosition(rs.getInt("position"));
    return entity;
  }

  private static PartitionShardProxiedEntity mapProxiedRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new PartitionShardProxiedEntity();
    entity.setPartitionGroup(rs.getString("partition_group"));
    entity.setPartitionId(rs.getInt("partition_id"));
    entity.setShardId(rs.getInt("shard_id"));
    entity.setPosition(rs.getInt("position"));
    entity.setProxiedShardId(rs.getInt("proxied_shard_id"));
    return entity;
  }

  private static PartitionShardMetaEntity mapMetaRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new PartitionShardMetaEntity();
    entity.setVersion(rs.getInt("version"));
    entity.setCreateTime(rs.getLong("create_time"));
    entity.setUpdateTime(rs.getLong("update_time"));
    entity.setMaxPartitionShardId(rs.getInt("max_partition_shard_id"));
    return entity;
  }

  private static PartitionShardRecord toRecord(
      final PartitionShardEntity entity, final List<PartitionShardProxiedEntity> proxied) {
    final var record = new PartitionShardRecord();
    toRecord(entity, proxied, record);
    return record;
  }

  private static void toRecord(
      final PartitionShardEntity entity,
      final List<PartitionShardProxiedEntity> proxied,
      final PartitionShardRecord record) {
    record
        .setPartitionGroup(entity.getPartitionGroup())
        .setPartitionId(entity.getPartitionId())
        .setShardId(entity.getShardId())
        .setSourcePartitionGroup(entity.getSourcePartitionGroup())
        .setSourcePartitionId(entity.getSourcePartitionId());
    for (final PartitionShardProxiedEntity proxiedEntity : proxied) {
      record.proxiedShardIds().add().setValue(proxiedEntity.getProxiedShardId());
    }
  }
}
