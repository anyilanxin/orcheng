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

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionInfoMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionMemberMetaEntity;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 分区信息子表（partition_info_meta + partition_member_meta）的行级读写与 Record↔实体转换，admin/business 域共用。
 *
 * <p>owner 三元组（owner_kind/owner_id/scope）定位一份分区信息集合；集合整体替换（与 KV put 整值替换语义一致）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class PartitionInfoMetaRows {
  private static final String DELETE =
      "DELETE FROM partition_info_meta WHERE owner_kind = ? AND owner_id = ? AND scope = ?";
  private static final String DELETE_MEMBERS =
      "DELETE FROM partition_member_meta WHERE owner_kind = ? AND owner_id = ? AND scope = ?";
  private static final String INSERT =
      "INSERT INTO partition_info_meta(owner_kind, owner_id, scope, position, partition_group, "
          + "partition_id, target_priority, primary_member_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?)";
  private static final String INSERT_MEMBER =
      "INSERT INTO partition_member_meta(owner_kind, owner_id, scope, partition_group, "
          + "partition_id, position, member_id, priority) VALUES(?, ?, ?, ?, ?, ?, ?, ?)";
  private static final String SELECT =
      "SELECT owner_kind, owner_id, scope, position, partition_group, partition_id, "
          + "target_priority, primary_member_id FROM partition_info_meta "
          + "WHERE owner_kind = ? AND owner_id = ? AND scope = ? ORDER BY position";
  private static final String SELECT_MEMBERS =
      "SELECT owner_kind, owner_id, scope, partition_group, partition_id, position, member_id, "
          + "priority FROM partition_member_meta WHERE owner_kind = ? AND owner_id = ? AND scope = ? "
          + "ORDER BY partition_group, partition_id, position";

  private PartitionInfoMetaRows() {}

  /** 整体替换一份分区信息集合（主行 + 成员子行），须在事务内调用。 */
  public static void replace(
      final JdbcTemplate jdbc,
      final String ownerKind,
      final long ownerId,
      final String scope,
      final List<PartitionInfoMetaEntity> infos,
      final List<PartitionMemberMetaEntity> members) {
    jdbc.update(DELETE_MEMBERS, ownerKind, ownerId, scope);
    jdbc.update(DELETE, ownerKind, ownerId, scope);
    for (final PartitionInfoMetaEntity info : infos) {
      jdbc.update(
          INSERT,
          info.getOwnerKind(),
          info.getOwnerId(),
          info.getScope(),
          info.getPosition(),
          info.getPartitionGroup(),
          info.getPartitionId(),
          info.getTargetPriority(),
          info.getPrimaryMemberId());
    }
    for (final PartitionMemberMetaEntity member : members) {
      jdbc.update(
          INSERT_MEMBER,
          member.getOwnerKind(),
          member.getOwnerId(),
          member.getScope(),
          member.getPartitionGroup(),
          member.getPartitionId(),
          member.getPosition(),
          member.getMemberId(),
          member.getPriority());
    }
  }

  /** 读取一份分区信息主行（position 保序）。 */
  public static List<PartitionInfoMetaEntity> loadInfos(
      final JdbcTemplate jdbc, final String ownerKind, final long ownerId, final String scope) {
    return jdbc.query(
        SELECT,
        (rs, rowNum) -> {
          final var entity = new PartitionInfoMetaEntity();
          entity.setOwnerKind(rs.getString("owner_kind"));
          entity.setOwnerId(rs.getLong("owner_id"));
          entity.setScope(rs.getString("scope"));
          entity.setPosition(rs.getInt("position"));
          entity.setPartitionGroup(rs.getString("partition_group"));
          entity.setPartitionId(rs.getInt("partition_id"));
          entity.setTargetPriority(rs.getInt("target_priority"));
          entity.setPrimaryMemberId(rs.getString("primary_member_id"));
          return entity;
        },
        ownerKind,
        ownerId,
        scope);
  }

  /** 读取该 owner+scope 的全部成员子行（按分区行分组序）。 */
  public static List<PartitionMemberMetaEntity> loadMembers(
      final JdbcTemplate jdbc, final String ownerKind, final long ownerId, final String scope) {
    return jdbc.query(
        SELECT_MEMBERS,
        (rs, rowNum) -> {
          final var entity = new PartitionMemberMetaEntity();
          entity.setOwnerKind(rs.getString("owner_kind"));
          entity.setOwnerId(rs.getLong("owner_id"));
          entity.setScope(rs.getString("scope"));
          entity.setPartitionGroup(rs.getString("partition_group"));
          entity.setPartitionId(rs.getInt("partition_id"));
          entity.setPosition(rs.getInt("position"));
          entity.setMemberId(rs.getString("member_id"));
          entity.setPriority(rs.getInt("priority"));
          return entity;
        },
        ownerKind,
        ownerId,
        scope);
  }

  /** Record → 主行实体（携带 owner 定位与 position）。 */
  public static PartitionInfoMetaEntity fromRecord(
      final String ownerKind,
      final long ownerId,
      final String scope,
      final int position,
      final PartitionInfoMetaRecord record) {
    final var entity = new PartitionInfoMetaEntity();
    entity.setOwnerKind(ownerKind);
    entity.setOwnerId(ownerId);
    entity.setScope(scope);
    entity.setPosition(position);
    entity.setPartitionGroup(record.getPartitionGroup());
    entity.setPartitionId(record.getPartitionId());
    entity.setTargetPriority(record.getTargetPriority());
    entity.setPrimaryMemberId(record.getPrimaryMemberId());
    return entity;
  }

  /** Record → 成员子行实体集（与主行同 owner 定位）。 */
  public static List<PartitionMemberMetaEntity> membersFromRecord(
      final String ownerKind,
      final long ownerId,
      final String scope,
      final PartitionInfoMetaRecord record) {
    final List<PartitionMemberMetaEntity> members = new ArrayList<>();
    int position = 0;
    for (final var member : record.members()) {
      final var entity = new PartitionMemberMetaEntity();
      entity.setOwnerKind(ownerKind);
      entity.setOwnerId(ownerId);
      entity.setScope(scope);
      entity.setPartitionGroup(record.getPartitionGroup());
      entity.setPartitionId(record.getPartitionId());
      entity.setPosition(position++);
      entity.setMemberId(member.getMemberId());
      entity.setPriority(member.getPriority());
      members.add(entity);
    }
    return members;
  }

  /** 主行实体 + 归属成员子行 → Record。 */
  public static PartitionInfoMetaRecord toRecord(
      final PartitionInfoMetaEntity info, final List<PartitionMemberMetaEntity> members) {
    final var record =
        new PartitionInfoMetaRecord()
            .setPartitionGroup(info.getPartitionGroup())
            .setPartitionId(info.getPartitionId())
            .setTargetPriority(info.getTargetPriority())
            .setPrimaryMemberId(info.getPrimaryMemberId());
    for (final PartitionMemberMetaEntity member : members) {
      record.members().add().setMemberId(member.getMemberId()).setPriority(member.getPriority());
    }
    return record;
  }
}
