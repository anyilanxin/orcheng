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
package com.anyilanxin.orcheng.store.admin.modules.admin;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchType;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.entity.AdminClusterMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.admin.entity.AdminDispatchPlanEntity;
import com.anyilanxin.orcheng.store.admin.modules.admin.entity.AdminDispatchPlanExecutionEntity;
import com.anyilanxin.orcheng.store.admin.modules.admin.entity.AdminPlanExecutionSnapshotEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionInfoMetaRows;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionInfoMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionMemberMetaEntity;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * admin 域仓储：admin 面调度计划（单槽）与执行明细的读写，跨表组装（计划+分区信息+执行数组）在本层完成。
 *
 * <p>语义对齐原 KV 实现：计划为单槽行（id=1）；计划内嵌执行数组落 {@code admin_plan_execution_snapshot}
 * （计划写入时的原样数组，独立时间线）；执行数据行按 executionId 主键；getNext 按计划内嵌序扫第一条 WAIT。
 * 读路径组装内嵌数组按快照序叠加执行行实时状态（快照仅保序与兜底——查询/展示必须拿到 live 状态， 否则明细永远停在创建时的 WAIT）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class AdminDomainStore {
  private static final String OWNER_CLUSTER_META = "ADMIN_CLUSTER_META";
  private static final String OWNER_DISPATCH_PLAN = "ADMIN_DISPATCH_PLAN";
  private static final String SCOPE_CURRENT = "CURRENT";
  private static final String SCOPE_LAST = "LAST";
  private static final String SCOPE_OLD = "OLD";

  private static final String SELECT_CLUSTER_META =
      "SELECT version, replication_factor, current_replication_factor, create_time, update_time "
          + "FROM admin_cluster_meta WHERE id = 1";
  private static final String UPSERT_CLUSTER_META =
      "INSERT INTO admin_cluster_meta(id, version, replication_factor, current_replication_factor, "
          + "create_time, update_time) VALUES(1, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
          + "version = excluded.version, replication_factor = excluded.replication_factor, "
          + "current_replication_factor = excluded.current_replication_factor, "
          + "create_time = excluded.create_time, update_time = excluded.update_time";

  private static final String SELECT_PLAN =
      "SELECT dispatch_plan_id, dispatch_plan_type, apply_plan, dispatch_state, "
          + "expect_replication_factor, initialize, old_replication_factor "
          + "FROM admin_dispatch_plan WHERE id = 1";
  private static final String UPSERT_PLAN =
      "INSERT INTO admin_dispatch_plan(id, dispatch_plan_id, dispatch_plan_type, apply_plan, "
          + "dispatch_state, expect_replication_factor, initialize, old_replication_factor) "
          + "VALUES(1, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
          + "dispatch_plan_id = excluded.dispatch_plan_id, "
          + "dispatch_plan_type = excluded.dispatch_plan_type, "
          + "apply_plan = excluded.apply_plan, dispatch_state = excluded.dispatch_state, "
          + "expect_replication_factor = excluded.expect_replication_factor, "
          + "initialize = excluded.initialize, old_replication_factor = excluded.old_replication_factor";

  // 执行行公共列（去计划 id 尾段）：快照插入列 = 前缀(dispatch_plan_id, plan_position) + 尾段，与绑定值一一对位
  // （曾因前缀再拼一次含 dispatch_plan_id 的全列造成列 15 值 14 整体错位，execution_member_id 恒 NULL 触发约束）
  private static final String EXECUTION_COLUMNS_AFTER_PLAN =
      "dispatch_plan_execution_id, execution_order, plan_data, "
          + "dispatch_start_time, dispatch_end_time, dispatch_execution_state, dispatch_message, "
          + "dispatch_member_id, due_date, partition_type, execution_type, execution_member_id";
  private static final String EXECUTION_COLUMNS =
      "dispatch_plan_id, " + EXECUTION_COLUMNS_AFTER_PLAN;
  private static final String SELECT_EXECUTION =
      "SELECT " + EXECUTION_COLUMNS + " FROM admin_dispatch_plan_execution";
  private static final String UPSERT_EXECUTION =
      "INSERT INTO admin_dispatch_plan_execution("
          + EXECUTION_COLUMNS
          + ") "
          + "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(dispatch_plan_execution_id) DO UPDATE SET "
          + "dispatch_plan_id = excluded.dispatch_plan_id, "
          + "execution_order = excluded.execution_order, plan_data = excluded.plan_data, "
          + "dispatch_start_time = excluded.dispatch_start_time, "
          + "dispatch_end_time = excluded.dispatch_end_time, "
          + "dispatch_execution_state = excluded.dispatch_execution_state, "
          + "dispatch_message = excluded.dispatch_message, "
          + "dispatch_member_id = excluded.dispatch_member_id, due_date = excluded.due_date, "
          + "partition_type = excluded.partition_type, execution_type = excluded.execution_type, "
          + "execution_member_id = excluded.execution_member_id";

  private static final String DELETE_EXECUTIONS_BY_PLAN =
      "DELETE FROM admin_dispatch_plan_execution WHERE dispatch_plan_id = ?";
  private static final String DELETE_SNAPSHOT =
      "DELETE FROM admin_plan_execution_snapshot WHERE dispatch_plan_id = ?";
  private static final String SELECT_SNAPSHOT =
      "SELECT dispatch_plan_id, plan_position, "
          + EXECUTION_COLUMNS_AFTER_PLAN
          + " "
          + "FROM admin_plan_execution_snapshot WHERE dispatch_plan_id = ? ORDER BY plan_position";
  private static final String INSERT_SNAPSHOT =
      "INSERT INTO admin_plan_execution_snapshot(dispatch_plan_id, plan_position, "
          + EXECUTION_COLUMNS_AFTER_PLAN
          + ") VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
  private static final String SELECT_SNAPSHOT_IDS =
      "SELECT dispatch_plan_execution_id FROM admin_plan_execution_snapshot "
          + "WHERE dispatch_plan_id = ? ORDER BY plan_position";

  private final JdbcTemplate jdbc;

  public AdminDomainStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
  }

  /** 到期访问器（admin 域当前无延迟处理，保留签名对齐）。 */
  public interface AdminDispatchDelayVisitor {
    boolean visit(AdminDispatchPlanRecord record);
  }

  // ---- 集群元数据 ----

  public void updateClusterMeta(final AdminClusterMetaRecord clusterMeta) {
    final var entity = new AdminClusterMetaEntity();
    entity.setVersion(clusterMeta.getVersion());
    entity.setReplicationFactor(clusterMeta.getReplicationFactor());
    entity.setCurrentReplicationFactor(clusterMeta.getCurrentReplicationFactor());
    entity.setCreateTime(clusterMeta.getCreateTime());
    entity.setUpdateTime(clusterMeta.getUpdateTime());
    jdbc.update(
        UPSERT_CLUSTER_META,
        entity.getVersion(),
        entity.getReplicationFactor(),
        entity.getCurrentReplicationFactor(),
        entity.getCreateTime(),
        entity.getUpdateTime());
    replaceSingleInfo(OWNER_CLUSTER_META, 1, SCOPE_CURRENT, clusterMeta.getMeta());
    replaceSingleInfo(OWNER_CLUSTER_META, 1, SCOPE_LAST, clusterMeta.getLastMeta());
  }

  public AdminClusterMetaRecord getClusterMeta() {
    final var entities = jdbc.query(SELECT_CLUSTER_META, AdminDomainStore::mapClusterMetaRow);
    if (entities.isEmpty()) {
      return null;
    }
    final AdminClusterMetaEntity entity = entities.getFirst();
    final var record =
        new AdminClusterMetaRecord()
            .setVersion(entity.getVersion())
            .setReplicationFactor(entity.getReplicationFactor())
            .setCurrentReplicationFactor(entity.getCurrentReplicationFactor())
            .setCreateTime(entity.getCreateTime())
            .setUpdateTime(entity.getUpdateTime());
    record.setMeta(loadSingleInfo(OWNER_CLUSTER_META, 1, SCOPE_CURRENT));
    record.setLastMeta(loadSingleInfo(OWNER_CLUSTER_META, 1, SCOPE_LAST));
    return record;
  }

  private static AdminClusterMetaEntity mapClusterMetaRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new AdminClusterMetaEntity();
    entity.setVersion(rs.getInt("version"));
    entity.setReplicationFactor(rs.getInt("replication_factor"));
    entity.setCurrentReplicationFactor(rs.getInt("current_replication_factor"));
    entity.setCreateTime(rs.getLong("create_time"));
    entity.setUpdateTime(rs.getLong("update_time"));
    return entity;
  }

  // ---- 调度计划 ----

  public void saveDispatchPlan(final AdminDispatchPlanRecord dispatchPlan) {
    updateDispatchPlan(dispatchPlan);
    for (final AdminDispatchPlanExecutionRecord planExecutionRecord :
        dispatchPlan.executionPlan()) {
      upsertExecution(planExecutionRecord);
    }
  }

  public void updateDispatchPlan(final AdminDispatchPlanRecord dispatchPlan) {
    final long dispatchPlanId = dispatchPlan.getDispatchPlanId();
    final var previousIds =
        jdbc.queryForList(
            "SELECT dispatch_plan_id FROM admin_dispatch_plan WHERE id = 1", Long.class);
    if (!previousIds.isEmpty()
        && previousIds.getFirst() != null
        && previousIds.getFirst() != dispatchPlanId) {
      final long previousPlanId = previousIds.getFirst();
      jdbc.update(DELETE_SNAPSHOT, previousPlanId);
      jdbc.update(DELETE_EXECUTIONS_BY_PLAN, previousPlanId);
      PartitionInfoMetaRows.replace(
          jdbc, OWNER_DISPATCH_PLAN, previousPlanId, SCOPE_CURRENT, List.of(), List.of());
      PartitionInfoMetaRows.replace(
          jdbc, OWNER_DISPATCH_PLAN, previousPlanId, SCOPE_OLD, List.of(), List.of());
    }
    final var entity = planEntityFrom(dispatchPlan);
    jdbc.update(
        UPSERT_PLAN,
        entity.getDispatchPlanId(),
        entity.getDispatchPlanType(),
        entity.isApplyPlan() ? 1 : 0,
        entity.getDispatchState(),
        entity.getExpectReplicationFactor(),
        entity.isInitialize() ? 1 : 0,
        entity.getOldReplicationFactor());
    replaceSingleInfo(OWNER_DISPATCH_PLAN, dispatchPlanId, SCOPE_CURRENT, dispatchPlan.getMeta());
    replaceSingleInfo(OWNER_DISPATCH_PLAN, dispatchPlanId, SCOPE_OLD, dispatchPlan.getOldMeta());
    // 计划内嵌数组整体重写（计划写入时的原样，独立于执行数据行时间线）
    jdbc.update(DELETE_SNAPSHOT, dispatchPlanId);
    int position = 0;
    for (final AdminDispatchPlanExecutionRecord execution : dispatchPlan.executionPlan()) {
      insertSnapshotRow(snapshotEntityFrom(dispatchPlanId, position++, execution));
    }
  }

  private static AdminDispatchPlanEntity planEntityFrom(final AdminDispatchPlanRecord record) {
    final var entity = new AdminDispatchPlanEntity();
    entity.setDispatchPlanId(record.getDispatchPlanId());
    entity.setDispatchPlanType(record.getDispatchPlanType().name());
    entity.setApplyPlan(record.isApplyPlan());
    entity.setDispatchState(record.getDispatchState().name());
    entity.setExpectReplicationFactor(record.getExpectReplicationFactor());
    entity.setInitialize(record.isInitialize());
    entity.setOldReplicationFactor(record.getOldReplicationFactor());
    return entity;
  }

  private void insertSnapshotRow(final AdminPlanExecutionSnapshotEntity entity) {
    jdbc.update(
        INSERT_SNAPSHOT,
        entity.getDispatchPlanId(),
        entity.getPlanPosition(),
        entity.getDispatchPlanExecutionId(),
        entity.getExecutionOrder(),
        entity.getPlanData(),
        entity.getDispatchStartTime(),
        entity.getDispatchEndTime(),
        entity.getDispatchExecutionState(),
        entity.getDispatchMessage(),
        entity.getDispatchMemberId(),
        entity.getDueDate(),
        entity.getPartitionType(),
        entity.getExecutionType(),
        entity.getExecutionMemberId());
  }

  private void upsertExecution(final AdminDispatchPlanExecutionRecord execution) {
    jdbc.update(
        UPSERT_EXECUTION,
        execution.getDispatchPlanId(),
        execution.getDispatchPlanExecutionId(),
        execution.getExecutionOrder(),
        execution.getPlanData(),
        execution.getDispatchStartTime(),
        execution.getDispatchEndTime(),
        execution.getDispatchExecutionState().name(),
        execution.getDispatchMessage(),
        execution.getDispatchMemberId(),
        execution.getDueDate(),
        execution.getPartitionType().name(),
        execution.getExecutionType().name(),
        execution.executionMemberId());
  }

  /** 明细开始执行：统一以 EXECUTED 状态落库作为在途标记，调用方无需预先设置状态。 */
  public void dispatchPlanExecution(final AdminDispatchPlanExecutionRecord dispatchPlanExecution) {
    upsertExecution(
        dispatchPlanExecution.setDispatchExecutionState(DispatchExecutionState.EXECUTED));
  }

  public void dispatchPlanExecutionFail(
      final long key, final AdminDispatchPlanExecutionRecord dispatchPlanExecution) {
    upsertExecution(dispatchPlanExecution);
  }

  public void dispatchPlanExecutionSuccess(
      final long key, final AdminDispatchPlanExecutionRecord dispatchPlanExecution) {
    upsertExecution(dispatchPlanExecution);
  }

  public AdminDispatchPlanRecord getDispatchPlan() {
    final var entities = jdbc.query(SELECT_PLAN, AdminDomainStore::mapPlanRow);
    if (entities.isEmpty()) {
      return null;
    }
    final AdminDispatchPlanEntity entity = entities.getFirst();
    final var record =
        new AdminDispatchPlanRecord()
            .setDispatchPlanId(entity.getDispatchPlanId())
            .setDispatchPlanType(AdminDispatchType.valueOf(entity.getDispatchPlanType()))
            .setApplyPlan(entity.isApplyPlan())
            .setDispatchState(DispatchPlanState.valueOf(entity.getDispatchState()))
            .setExpectReplicationFactor(entity.getExpectReplicationFactor())
            .setInitialize(entity.isInitialize())
            .setOldReplicationFactor(entity.getOldReplicationFactor());
    record.setMeta(loadSingleInfo(OWNER_DISPATCH_PLAN, entity.getDispatchPlanId(), SCOPE_CURRENT));
    record.setOldMeta(loadSingleInfo(OWNER_DISPATCH_PLAN, entity.getDispatchPlanId(), SCOPE_OLD));
    for (final AdminPlanExecutionSnapshotEntity snapshot :
        jdbc.query(SELECT_SNAPSHOT, AdminDomainStore::mapSnapshotRow, entity.getDispatchPlanId())) {
      final AdminDispatchPlanExecutionRecord execution = record.executionPlan().add();
      snapshotIntoRecord(snapshot, execution);
      // 快照是计划写入时的原样数组（仅保序与兜底），状态/起止时间等执行时间线以明细行为实时准：
      // 组装内嵌数组必须叠加 live 行，否则查询/展示读到的明细永远停在创建时的 WAIT（进度恒 0）
      final AdminDispatchPlanExecutionEntity live =
          findExecutionEntity(snapshot.getDispatchPlanExecutionId());
      if (live != null) {
        executionIntoRecord(live, execution);
      }
    }
    return record;
  }

  private static AdminDispatchPlanEntity mapPlanRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new AdminDispatchPlanEntity();
    entity.setDispatchPlanId(rs.getLong("dispatch_plan_id"));
    entity.setDispatchPlanType(rs.getString("dispatch_plan_type"));
    entity.setApplyPlan(rs.getInt("apply_plan") != 0);
    entity.setDispatchState(rs.getString("dispatch_state"));
    entity.setExpectReplicationFactor(rs.getInt("expect_replication_factor"));
    entity.setInitialize(rs.getInt("initialize") != 0);
    entity.setOldReplicationFactor(rs.getInt("old_replication_factor"));
    return entity;
  }

  public AdminDispatchPlanExecutionRecord getDispatchPlanExecution(final long key) {
    final AdminDispatchPlanExecutionEntity entity = findExecutionEntity(key);
    return entity == null ? null : toExecutionRecord(entity);
  }

  private AdminDispatchPlanExecutionEntity findExecutionEntity(final long key) {
    final var entities =
        jdbc.query(
            SELECT_EXECUTION + " WHERE dispatch_plan_execution_id = ?",
            AdminDomainStore::mapExecutionRow,
            key);
    return entities.isEmpty() ? null : entities.getFirst();
  }

  /** 按计划内嵌执行顺序返回第一条尚未开始（WAIT）的执行明细，全部已开始或终态时返回 null。 */
  public AdminDispatchPlanExecutionRecord getNextDispatchPlanExecution() {
    final AdminDispatchPlanRecord dispatchPlan = getDispatchPlan();
    if (dispatchPlan == null) {
      return null;
    }
    final List<Long> orderedIds =
        jdbc.queryForList(SELECT_SNAPSHOT_IDS, Long.class, dispatchPlan.getDispatchPlanId());
    for (final long executionId : orderedIds) {
      final AdminDispatchPlanExecutionRecord stored = getDispatchPlanExecution(executionId);
      if (stored != null && stored.getDispatchExecutionState() == DispatchExecutionState.WAIT) {
        return stored;
      }
    }
    return null;
  }

  /** admin 域当前无延迟调度处理，恒返回 0（对齐原实现）。 */
  public Long processDispatchDelayBefore(
      final long timestamp, final AdminDispatchDelayVisitor delayTimerVisitor) {
    return 0L;
  }

  // ---- 私有映射 ----

  private void replaceSingleInfo(
      final String ownerKind,
      final long ownerId,
      final String scope,
      final PartitionInfoMetaRecord record) {
    final List<PartitionInfoMetaEntity> infos = new ArrayList<>();
    final List<PartitionMemberMetaEntity> members = new ArrayList<>();
    infos.add(PartitionInfoMetaRows.fromRecord(ownerKind, ownerId, scope, 0, record));
    members.addAll(PartitionInfoMetaRows.membersFromRecord(ownerKind, ownerId, scope, record));
    PartitionInfoMetaRows.replace(jdbc, ownerKind, ownerId, scope, infos, members);
  }

  private PartitionInfoMetaRecord loadSingleInfo(
      final String ownerKind, final long ownerId, final String scope) {
    final var infos = PartitionInfoMetaRows.loadInfos(jdbc, ownerKind, ownerId, scope);
    if (infos.isEmpty()) {
      return new PartitionInfoMetaRecord();
    }
    return PartitionInfoMetaRows.toRecord(
        infos.getFirst(), PartitionInfoMetaRows.loadMembers(jdbc, ownerKind, ownerId, scope));
  }

  private static AdminPlanExecutionSnapshotEntity snapshotEntityFrom(
      final long dispatchPlanId,
      final int position,
      final AdminDispatchPlanExecutionRecord record) {
    final var entity = new AdminPlanExecutionSnapshotEntity();
    entity.setDispatchPlanId(dispatchPlanId);
    entity.setPlanPosition(position);
    entity.setDispatchPlanExecutionId(record.getDispatchPlanExecutionId());
    entity.setExecutionOrder(record.getExecutionOrder());
    entity.setPlanData(record.getPlanData());
    entity.setDispatchStartTime(record.getDispatchStartTime());
    entity.setDispatchEndTime(record.getDispatchEndTime());
    entity.setDispatchExecutionState(record.getDispatchExecutionState().name());
    entity.setDispatchMessage(record.getDispatchMessage());
    entity.setDispatchMemberId(record.getDispatchMemberId());
    entity.setDueDate(record.getDueDate());
    entity.setPartitionType(record.getPartitionType().name());
    entity.setExecutionType(record.getExecutionType().name());
    entity.setExecutionMemberId(record.executionMemberId());
    return entity;
  }

  private static AdminPlanExecutionSnapshotEntity mapSnapshotRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new AdminPlanExecutionSnapshotEntity();
    entity.setDispatchPlanId(rs.getLong("dispatch_plan_id"));
    entity.setPlanPosition(rs.getInt("plan_position"));
    entity.setDispatchPlanExecutionId(rs.getLong("dispatch_plan_execution_id"));
    entity.setExecutionOrder(rs.getInt("execution_order"));
    entity.setPlanData(rs.getBytes("plan_data"));
    entity.setDispatchStartTime(rs.getLong("dispatch_start_time"));
    entity.setDispatchEndTime(rs.getLong("dispatch_end_time"));
    entity.setDispatchExecutionState(rs.getString("dispatch_execution_state"));
    entity.setDispatchMessage(rs.getString("dispatch_message"));
    entity.setDispatchMemberId(rs.getString("dispatch_member_id"));
    entity.setDueDate(rs.getLong("due_date"));
    entity.setPartitionType(rs.getString("partition_type"));
    entity.setExecutionType(rs.getString("execution_type"));
    entity.setExecutionMemberId(rs.getString("execution_member_id"));
    return entity;
  }

  private static AdminDispatchPlanExecutionEntity mapExecutionRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new AdminDispatchPlanExecutionEntity();
    entity.setDispatchPlanId(rs.getLong("dispatch_plan_id"));
    entity.setDispatchPlanExecutionId(rs.getLong("dispatch_plan_execution_id"));
    entity.setExecutionOrder(rs.getInt("execution_order"));
    entity.setPlanData(rs.getBytes("plan_data"));
    entity.setDispatchStartTime(rs.getLong("dispatch_start_time"));
    entity.setDispatchEndTime(rs.getLong("dispatch_end_time"));
    entity.setDispatchExecutionState(rs.getString("dispatch_execution_state"));
    entity.setDispatchMessage(rs.getString("dispatch_message"));
    entity.setDispatchMemberId(rs.getString("dispatch_member_id"));
    entity.setDueDate(rs.getLong("due_date"));
    entity.setPartitionType(rs.getString("partition_type"));
    entity.setExecutionType(rs.getString("execution_type"));
    entity.setExecutionMemberId(rs.getString("execution_member_id"));
    return entity;
  }

  private static AdminDispatchPlanExecutionRecord toExecutionRecord(
      final AdminDispatchPlanExecutionEntity entity) {
    final var record = new AdminDispatchPlanExecutionRecord();
    executionIntoRecord(entity, record);
    return record;
  }

  private static void snapshotIntoRecord(
      final AdminPlanExecutionSnapshotEntity snapshot,
      final AdminDispatchPlanExecutionRecord record) {
    final var entity = new AdminDispatchPlanExecutionEntity();
    entity.setDispatchPlanId(snapshot.getDispatchPlanId());
    entity.setDispatchPlanExecutionId(snapshot.getDispatchPlanExecutionId());
    entity.setExecutionOrder(snapshot.getExecutionOrder());
    entity.setPlanData(snapshot.getPlanData());
    entity.setDispatchStartTime(snapshot.getDispatchStartTime());
    entity.setDispatchEndTime(snapshot.getDispatchEndTime());
    entity.setDispatchExecutionState(snapshot.getDispatchExecutionState());
    entity.setDispatchMessage(snapshot.getDispatchMessage());
    entity.setDispatchMemberId(snapshot.getDispatchMemberId());
    entity.setDueDate(snapshot.getDueDate());
    entity.setPartitionType(snapshot.getPartitionType());
    entity.setExecutionType(snapshot.getExecutionType());
    entity.setExecutionMemberId(snapshot.getExecutionMemberId());
    executionIntoRecord(entity, record);
  }

  private static void executionIntoRecord(
      final AdminDispatchPlanExecutionEntity entity,
      final AdminDispatchPlanExecutionRecord record) {
    record
        .setDispatchPlanId(entity.getDispatchPlanId())
        .setDispatchPlanExecutionId(entity.getDispatchPlanExecutionId())
        .setExecutionOrder(entity.getExecutionOrder())
        .setPlanData(entity.getPlanData())
        .setDispatchStartTime(entity.getDispatchStartTime())
        .setDispatchEndTime(entity.getDispatchEndTime())
        .setDispatchExecutionState(
            DispatchExecutionState.valueOf(entity.getDispatchExecutionState()))
        .setDispatchMessage(entity.getDispatchMessage())
        .setDispatchMemberId(entity.getDispatchMemberId())
        .setDueDate(entity.getDueDate())
        .setPartitionType(PartitionType.valueOf(entity.getPartitionType()))
        .setExecutionType(PartitionExecutionType.valueOf(entity.getExecutionType()))
        .setExecutionMemberId(entity.getExecutionMemberId());
  }
}
