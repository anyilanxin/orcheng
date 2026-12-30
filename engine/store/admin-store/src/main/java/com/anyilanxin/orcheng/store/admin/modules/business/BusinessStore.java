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
package com.anyilanxin.orcheng.store.admin.modules.business;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.DispatchPlanType;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.entity.BusinessClusterMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.business.entity.BusinessDispatchPlanEntity;
import com.anyilanxin.orcheng.store.admin.modules.business.entity.BusinessDispatchPlanExecutionEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionInfoMetaRows;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionInfoMetaEntity;
import com.anyilanxin.orcheng.store.admin.modules.partition.entity.PartitionMemberMetaEntity;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 业务域仓储：业务面调度计划（双槽：当前+前任，完结时 GC 前任）与执行明细（in_order 队列位）的读写，跨表组装在本层完成。
 *
 * <p>语义对齐原 KV 实现：执行明细的 ORDER 索引列族等价于 {@code in_order} 队列位（领取置 0、非终态失败回插置 1）；getNext
 * 取队首非终态；计划挂载执行明细按 executionId 升序；-1 = 最新（最大）计划 id。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class BusinessStore {
  private static final String OWNER_CLUSTER_META = "BUSINESS_CLUSTER_META";
  private static final String OWNER_DISPATCH_PLAN = "BUSINESS_DISPATCH_PLAN";
  private static final String SCOPE_CURRENT = "CURRENT";
  private static final String SCOPE_LAST = "LAST";
  private static final String SCOPE_OLD = "OLD";

  private static final String SELECT_CLUSTER_META =
      "SELECT version, replication_factor, current_replication_factor, create_time, update_time, "
          + "current_partition_count FROM business_cluster_meta WHERE id = 1";
  private static final String UPSERT_CLUSTER_META =
      "INSERT INTO business_cluster_meta(id, version, replication_factor, current_replication_factor, "
          + "create_time, update_time, current_partition_count) VALUES(1, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(id) DO UPDATE SET version = excluded.version, "
          + "replication_factor = excluded.replication_factor, "
          + "current_replication_factor = excluded.current_replication_factor, "
          + "create_time = excluded.create_time, update_time = excluded.update_time, "
          + "current_partition_count = excluded.current_partition_count";

  private static final String PLAN_COLUMNS =
      "dispatch_plan_id, dispatch_plan_type, apply_plan, dispatch_state, expect_partitions_count, "
          + "initialize, expect_replication_factor, old_partitions_count, old_replication_factor";
  private static final String SELECT_PLANS =
      "SELECT " + PLAN_COLUMNS + " FROM business_dispatch_plan ORDER BY dispatch_plan_id";
  private static final String SELECT_PLAN_BY_ID =
      "SELECT " + PLAN_COLUMNS + " FROM business_dispatch_plan WHERE dispatch_plan_id = ?";
  private static final String UPSERT_PLAN =
      "INSERT INTO business_dispatch_plan("
          + PLAN_COLUMNS
          + ") VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(dispatch_plan_id) DO UPDATE SET dispatch_plan_type = excluded.dispatch_plan_type, "
          + "apply_plan = excluded.apply_plan, dispatch_state = excluded.dispatch_state, "
          + "expect_partitions_count = excluded.expect_partitions_count, "
          + "initialize = excluded.initialize, "
          + "expect_replication_factor = excluded.expect_replication_factor, "
          + "old_partitions_count = excluded.old_partitions_count, "
          + "old_replication_factor = excluded.old_replication_factor";
  private static final String DELETE_PLAN =
      "DELETE FROM business_dispatch_plan WHERE dispatch_plan_id = ?";

  private static final String EXECUTION_COLUMNS =
      "dispatch_plan_id, dispatch_plan_execution_id, execution_order, plan_data, dispatch_start_time, "
          + "dispatch_end_time, dispatch_execution_state, dispatch_message, dispatch_member_id, due_date, "
          + "partition_type, execution_type, execution_member_id, dispatch_plan_type, dispatch_remaining";
  private static final String SELECT_EXECUTIONS =
      "SELECT " + EXECUTION_COLUMNS + " FROM business_dispatch_plan_execution";
  private static final String UPSERT_EXECUTION =
      "INSERT INTO business_dispatch_plan_execution("
          + EXECUTION_COLUMNS
          + ", in_order) "
          + "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(dispatch_plan_id, dispatch_plan_execution_id) DO UPDATE SET "
          + "execution_order = excluded.execution_order, plan_data = excluded.plan_data, "
          + "dispatch_start_time = excluded.dispatch_start_time, "
          + "dispatch_end_time = excluded.dispatch_end_time, "
          + "dispatch_execution_state = excluded.dispatch_execution_state, "
          + "dispatch_message = excluded.dispatch_message, "
          + "dispatch_member_id = excluded.dispatch_member_id, due_date = excluded.due_date, "
          + "partition_type = excluded.partition_type, execution_type = excluded.execution_type, "
          + "execution_member_id = excluded.execution_member_id, "
          + "dispatch_plan_type = excluded.dispatch_plan_type, "
          + "dispatch_remaining = excluded.dispatch_remaining, in_order = excluded.in_order";
  private static final String DELETE_EXECUTIONS =
      "DELETE FROM business_dispatch_plan_execution WHERE dispatch_plan_id = ?";
  private static final String CLAIM_EXECUTION =
      "UPDATE business_dispatch_plan_execution "
          + "SET in_order = 0, dispatch_execution_state = 'EXECUTED', dispatch_start_time = ? "
          + "WHERE dispatch_plan_id = ? AND dispatch_plan_execution_id = ?";
  private static final String SELECT_NEXT_EXECUTION =
      "SELECT "
          + EXECUTION_COLUMNS
          + " FROM business_dispatch_plan_execution "
          + "WHERE dispatch_plan_id = ? AND in_order = 1 "
          + "AND dispatch_execution_state NOT IN ('SUCCEED', 'FAILED') "
          + "ORDER BY execution_order, dispatch_plan_execution_id LIMIT 1";

  private static final String SELECT_LAST_POINTER =
      "SELECT dispatch_plan_id FROM business_dispatch_plan_last WHERE id = 1";
  private static final String UPSERT_LAST_POINTER =
      "INSERT INTO business_dispatch_plan_last(id, dispatch_plan_id) VALUES(1, ?) "
          + "ON CONFLICT(id) DO UPDATE SET dispatch_plan_id = excluded.dispatch_plan_id";

  private final JdbcTemplate jdbc;

  public BusinessStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
  }

  // ---- 集群元数据 ----

  public void saveClusterMeta(final BusinessClusterMetaRecord clusterMeta) {
    updateClusterMeta(clusterMeta);
  }

  public void updateClusterMeta(final BusinessClusterMetaRecord clusterMeta) {
    final var entity = new BusinessClusterMetaEntity();
    entity.setVersion(clusterMeta.getVersion());
    entity.setReplicationFactor(clusterMeta.getReplicationFactor());
    entity.setCurrentReplicationFactor(clusterMeta.getCurrentReplicationFactor());
    entity.setCreateTime(clusterMeta.getCreateTime());
    entity.setUpdateTime(clusterMeta.getUpdateTime());
    entity.setCurrentPartitionCount(clusterMeta.getCurrentPartitionCount());
    jdbc.update(
        UPSERT_CLUSTER_META,
        entity.getVersion(),
        entity.getReplicationFactor(),
        entity.getCurrentReplicationFactor(),
        entity.getCreateTime(),
        entity.getUpdateTime(),
        entity.getCurrentPartitionCount());
    replaceInfoList(OWNER_CLUSTER_META, 1, SCOPE_CURRENT, clusterMeta.meta());
    replaceInfoList(OWNER_CLUSTER_META, 1, SCOPE_LAST, clusterMeta.lastMeta());
  }

  public BusinessClusterMetaRecord getClusterMeta() {
    final var entities = jdbc.query(SELECT_CLUSTER_META, BusinessStore::mapClusterMetaRow);
    if (entities.isEmpty()) {
      return null;
    }
    final BusinessClusterMetaEntity entity = entities.getFirst();
    final var record =
        new BusinessClusterMetaRecord()
            .setVersion(entity.getVersion())
            .setReplicationFactor(entity.getReplicationFactor())
            .setCurrentReplicationFactor(entity.getCurrentReplicationFactor())
            .setCreateTime(entity.getCreateTime())
            .setUpdateTime(entity.getUpdateTime())
            .setCurrentPartitionCount(entity.getCurrentPartitionCount());
    appendInfos(record.meta(), OWNER_CLUSTER_META, 1, SCOPE_CURRENT);
    appendInfos(record.lastMeta(), OWNER_CLUSTER_META, 1, SCOPE_LAST);
    return record;
  }

  /** 当前拓扑中包含指定成员的分区列表。 */
  public List<PartitionInfoMetaRecord> getPartitionInfoMeta(final String memberId) {
    final List<PartitionInfoMetaRecord> metaRecords = new ArrayList<>();
    final BusinessClusterMetaRecord clusterMeta = getClusterMeta();
    if (clusterMeta == null) {
      return metaRecords;
    }
    for (final PartitionInfoMetaRecord metaRecord : clusterMeta.getMetaRecord()) {
      if (metaRecord.toMetadata().members().contains(MemberId.from(memberId))) {
        metaRecords.add(metaRecord);
      }
    }
    return metaRecords;
  }

  public PartitionInfoMetaRecord getPartitionMeta(
      final String partitionGroup, final int partitionId) {
    final BusinessClusterMetaRecord clusterMeta = getClusterMeta();
    if (clusterMeta != null) {
      for (final PartitionInfoMetaRecord metaRecord : clusterMeta.getMetaRecord()) {
        if (partitionGroup.equals(metaRecord.getPartitionGroup())
            && partitionId == metaRecord.getPartitionId()) {
          return metaRecord;
        }
      }
    }
    return null;
  }

  // ---- 调度计划 ----

  public void delayedDispatchPlan(final BusinessDispatchPlanRecord dispatchPlan) {
    updateDispatchPlan(dispatchPlan);
  }

  public void saveDispatchPlan(final BusinessDispatchPlanRecord dispatchPlan) {
    updateDispatchPlan(dispatchPlan);
    for (final BusinessDispatchPlanExecutionRecord planExecutionRecord :
        dispatchPlan.executionPlan()) {
      upsertExecution(planExecutionRecord, true);
    }
  }

  public void updateDispatchPlan(final BusinessDispatchPlanRecord dispatchPlan) {
    final long dispatchPlanId = dispatchPlan.getDispatchPlanId();
    final var entity = planEntityFrom(dispatchPlan);
    jdbc.update(
        UPSERT_PLAN,
        entity.getDispatchPlanId(),
        entity.getDispatchPlanType(),
        entity.isApplyPlan() ? 1 : 0,
        entity.getDispatchState(),
        entity.getExpectPartitionsCount(),
        entity.isInitialize() ? 1 : 0,
        entity.getExpectReplicationFactor(),
        entity.getOldPartitionsCount(),
        entity.getOldReplicationFactor());
    replaceInfoList(OWNER_DISPATCH_PLAN, dispatchPlanId, SCOPE_CURRENT, dispatchPlan.meta());
    replaceInfoList(OWNER_DISPATCH_PLAN, dispatchPlanId, SCOPE_OLD, dispatchPlan.oldMeta());
  }

  /** 计划完结：GC 前任（计划+明细+分区信息+转移 shard），当前计划终态落库，"最新完结"指针前移。 */
  public void dispatchPlanComplete(final BusinessDispatchPlanRecord dispatchPlan) {
    final long dispatchPlanId = dispatchPlan.getDispatchPlanId();
    final var lastPointers = jdbc.queryForList(SELECT_LAST_POINTER, Long.class);
    if (!lastPointers.isEmpty() && lastPointers.getFirst() != dispatchPlanId) {
      final long previousPlanId = lastPointers.getFirst();
      // GC 前任完结计划（首份完结计划无前任，跳过）
      jdbc.update(DELETE_PLAN, previousPlanId);
      jdbc.update(DELETE_EXECUTIONS, previousPlanId);
      PartitionInfoMetaRows.replace(
          jdbc, OWNER_DISPATCH_PLAN, previousPlanId, SCOPE_CURRENT, List.of(), List.of());
      PartitionInfoMetaRows.replace(
          jdbc, OWNER_DISPATCH_PLAN, previousPlanId, SCOPE_OLD, List.of(), List.of());
    }
    // 当前计划终态落库（SUCCEED/FAILED 由处理器置好）：单槽闸门按此判定放行，缺失即僵尸占坑
    updateDispatchPlan(dispatchPlan);
    // "最新完结计划"指针前移到当前计划
    jdbc.update(UPSERT_LAST_POINTER, dispatchPlanId);
  }

  /** 明细领取派发：移出串行队列并置 EXECUTED 与开始时间（对齐 AdminDomainStore，供取消补偿识别在途 FREEZE/LEAVE）。 */
  public void dispatchPlanExecution(
      final BusinessDispatchPlanExecutionRecord dispatchPlanExecution) {
    jdbc.update(
        CLAIM_EXECUTION,
        dispatchPlanExecution.getDispatchStartTime(),
        dispatchPlanExecution.getDispatchPlanId(),
        dispatchPlanExecution.getDispatchPlanExecutionId());
  }

  public void dispatchPlanExecutionFail(
      final long key, final BusinessDispatchPlanExecutionRecord dispatchPlanExecution) {
    // 失败待重试（明细回退 WAIT）：回插串行队列，链头保持在重试执行上直至终态；
    // 终态 FAILED 不回插，避免已完结明细被 getNext 再次取到
    upsertExecution(
        dispatchPlanExecution,
        dispatchPlanExecution.getDispatchExecutionState() != DispatchExecutionState.FAILED);
  }

  public void dispatchPlanExecutionSuccess(
      final long key, final BusinessDispatchPlanExecutionRecord dispatchPlanExecution) {
    upsertExecution(dispatchPlanExecution, false);
  }

  public void dispatchPlanExecutionProgress(
      final long key, final BusinessDispatchPlanExecutionRecord dispatchPlanExecution) {
    upsertExecution(dispatchPlanExecution, false);
  }

  private void upsertExecution(
      final BusinessDispatchPlanExecutionRecord execution, final boolean inOrder) {
    final var entity = executionEntityFrom(execution);
    entity.setInOrder(inOrder);
    jdbc.update(
        UPSERT_EXECUTION,
        entity.getDispatchPlanId(),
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
        entity.getExecutionMemberId(),
        entity.getDispatchPlanType(),
        entity.getDispatchRemaining(),
        entity.isInOrder() ? 1 : 0);
  }

  /** 队首下一条待派发明细（跳过终态残留条目），无则 null。 */
  public BusinessDispatchPlanExecutionRecord getNextDispatchPlanExecution(
      final long dispatchPlanId) {
    final var entities =
        jdbc.query(SELECT_NEXT_EXECUTION, BusinessStore::mapExecutionRow, dispatchPlanId);
    return entities.isEmpty() ? null : toExecutionRecord(entities.getFirst());
  }

  /** 全部计划（含分区信息与转移 shard，不含执行明细——对齐原列表读语义）。 */
  public List<BusinessDispatchPlanRecord> getDispatchPlans() {
    final List<BusinessDispatchPlanRecord> plans = new ArrayList<>();
    for (final BusinessDispatchPlanEntity entity :
        jdbc.query(SELECT_PLANS, BusinessStore::mapPlanRow)) {
      plans.add(toPlanRecord(entity));
    }
    return plans;
  }

  /** 读取计划；dispatchPlanId &lt; 0（如 -1）时取最大计划 id（最新计划记录必留——前任仅在后续计划完结时才被 GC）。 */
  public BusinessDispatchPlanRecord getDispatchPlan(final long dispatchPlanId) {
    long targetPlanId = dispatchPlanId;
    if (targetPlanId < 0) {
      final var maxPlanId =
          jdbc.queryForList("SELECT MAX(dispatch_plan_id) FROM business_dispatch_plan", Long.class);
      if (maxPlanId.isEmpty() || maxPlanId.getFirst() == null || maxPlanId.getFirst() < 0) {
        return null;
      }
      targetPlanId = maxPlanId.getFirst();
    }
    final var entities = jdbc.query(SELECT_PLAN_BY_ID, BusinessStore::mapPlanRow, targetPlanId);
    if (entities.isEmpty()) {
      return null;
    }
    final var planRecord = toPlanRecord(entities.getFirst());
    // 挂载执行明细（按 execution_order 升序，与动态插槽重写及 getNextDispatchPlanExecution 顺序契约一致）
    for (final BusinessDispatchPlanExecutionEntity execution :
        jdbc.query(
            SELECT_EXECUTIONS
                + " WHERE dispatch_plan_id = ? ORDER BY execution_order, dispatch_plan_execution_id",
            BusinessStore::mapExecutionRow,
            targetPlanId)) {
      executionIntoRecord(execution, planRecord.executionPlan().add());
    }
    return planRecord;
  }

  public BusinessDispatchPlanExecutionRecord getDispatchPlanExecution(
      final long dispatchPlanId, final long dispatchPlanExecutionId) {
    final var entities =
        jdbc.query(
            SELECT_EXECUTIONS + " WHERE dispatch_plan_id = ? AND dispatch_plan_execution_id = ?",
            BusinessStore::mapExecutionRow,
            dispatchPlanId,
            dispatchPlanExecutionId);
    return entities.isEmpty() ? null : toExecutionRecord(entities.getFirst());
  }

  // ---- 私有映射 ----

  private void replaceInfoList(
      final String ownerKind,
      final long ownerId,
      final String scope,
      final Iterable<PartitionInfoMetaRecord> records) {
    final List<PartitionInfoMetaEntity> infos = new ArrayList<>();
    final List<PartitionMemberMetaEntity> members = new ArrayList<>();
    int position = 0;
    for (final PartitionInfoMetaRecord record : records) {
      infos.add(PartitionInfoMetaRows.fromRecord(ownerKind, ownerId, scope, position++, record));
      members.addAll(PartitionInfoMetaRows.membersFromRecord(ownerKind, ownerId, scope, record));
    }
    PartitionInfoMetaRows.replace(jdbc, ownerKind, ownerId, scope, infos, members);
  }

  private void appendInfos(
      final com.anyilanxin.orcheng.structpack.property.ArrayProperty<PartitionInfoMetaRecord>
          target,
      final String ownerKind,
      final long ownerId,
      final String scope) {
    final var infos = PartitionInfoMetaRows.loadInfos(jdbc, ownerKind, ownerId, scope);
    final var members = PartitionInfoMetaRows.loadMembers(jdbc, ownerKind, ownerId, scope);
    for (final PartitionInfoMetaEntity info : infos) {
      final List<PartitionMemberMetaEntity> own = new ArrayList<>();
      for (final PartitionMemberMetaEntity member : members) {
        if (member.getPartitionGroup().equals(info.getPartitionGroup())
            && member.getPartitionId() == info.getPartitionId()) {
          own.add(member);
        }
      }
      final var element = target.add();
      final var composed = PartitionInfoMetaRows.toRecord(info, own);
      element
          .setPartitionGroup(composed.getPartitionGroup())
          .setPartitionId(composed.getPartitionId())
          .setTargetPriority(composed.getTargetPriority())
          .setPrimaryMemberId(composed.getPrimaryMemberId());
      for (final var member : composed.members()) {
        element.members().add().setMemberId(member.getMemberId()).setPriority(member.getPriority());
      }
    }
  }

  private static BusinessClusterMetaEntity mapClusterMetaRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new BusinessClusterMetaEntity();
    entity.setVersion(rs.getInt("version"));
    entity.setReplicationFactor(rs.getInt("replication_factor"));
    entity.setCurrentReplicationFactor(rs.getInt("current_replication_factor"));
    entity.setCreateTime(rs.getLong("create_time"));
    entity.setUpdateTime(rs.getLong("update_time"));
    entity.setCurrentPartitionCount(rs.getInt("current_partition_count"));
    return entity;
  }

  private static BusinessDispatchPlanEntity mapPlanRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new BusinessDispatchPlanEntity();
    entity.setDispatchPlanId(rs.getLong("dispatch_plan_id"));
    entity.setDispatchPlanType(rs.getString("dispatch_plan_type"));
    entity.setApplyPlan(rs.getBoolean("apply_plan"));
    entity.setDispatchState(rs.getString("dispatch_state"));
    entity.setExpectPartitionsCount(rs.getInt("expect_partitions_count"));
    entity.setInitialize(rs.getBoolean("initialize"));
    entity.setExpectReplicationFactor(rs.getInt("expect_replication_factor"));
    entity.setOldPartitionsCount(rs.getInt("old_partitions_count"));
    entity.setOldReplicationFactor(rs.getInt("old_replication_factor"));
    return entity;
  }

  private static BusinessDispatchPlanEntity planEntityFrom(
      final BusinessDispatchPlanRecord record) {
    final var entity = new BusinessDispatchPlanEntity();
    entity.setDispatchPlanId(record.getDispatchPlanId());
    entity.setDispatchPlanType(record.getDispatchPlanType().name());
    entity.setApplyPlan(record.isApplyPlan());
    entity.setDispatchState(record.getDispatchState().name());
    entity.setExpectPartitionsCount(record.getExpectPartitionsCount());
    entity.setInitialize(record.isInitialize());
    entity.setExpectReplicationFactor(record.getExpectReplicationFactor());
    entity.setOldPartitionsCount(record.getOldPartitionsCount());
    entity.setOldReplicationFactor(record.getOldReplicationFactor());
    return entity;
  }

  private BusinessDispatchPlanRecord toPlanRecord(final BusinessDispatchPlanEntity entity) {
    final var record =
        new BusinessDispatchPlanRecord()
            .setDispatchPlanId(entity.getDispatchPlanId())
            .setDispatchPlanType(BusinessDispatchType.valueOf(entity.getDispatchPlanType()))
            .setApplyPlan(entity.isApplyPlan())
            .setDispatchState(DispatchPlanState.valueOf(entity.getDispatchState()))
            .setExpectPartitionsCount(entity.getExpectPartitionsCount())
            .setInitialize(entity.isInitialize())
            .setExpectReplicationFactor(entity.getExpectReplicationFactor())
            .setOldPartitionsCount(entity.getOldPartitionsCount())
            .setOldReplicationFactor(entity.getOldReplicationFactor());
    appendInfos(record.meta(), OWNER_DISPATCH_PLAN, entity.getDispatchPlanId(), SCOPE_CURRENT);
    appendInfos(record.oldMeta(), OWNER_DISPATCH_PLAN, entity.getDispatchPlanId(), SCOPE_OLD);
    return record;
  }

  private static BusinessDispatchPlanExecutionEntity executionEntityFrom(
      final BusinessDispatchPlanExecutionRecord record) {
    final var entity = new BusinessDispatchPlanExecutionEntity();
    entity.setDispatchPlanId(record.getDispatchPlanId());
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
    entity.setDispatchPlanType(record.getDispatchPlanType().name());
    entity.setDispatchRemaining(record.getDispatchRemaining());
    return entity;
  }

  private static BusinessDispatchPlanExecutionEntity mapExecutionRow(
      final java.sql.ResultSet rs, final int rowNum) throws java.sql.SQLException {
    final var entity = new BusinessDispatchPlanExecutionEntity();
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
    entity.setDispatchPlanType(rs.getString("dispatch_plan_type"));
    entity.setDispatchRemaining(rs.getLong("dispatch_remaining"));
    return entity;
  }

  private static BusinessDispatchPlanExecutionRecord toExecutionRecord(
      final BusinessDispatchPlanExecutionEntity entity) {
    final var record = new BusinessDispatchPlanExecutionRecord();
    executionIntoRecord(entity, record);
    return record;
  }

  private static void executionIntoRecord(
      final BusinessDispatchPlanExecutionEntity entity,
      final BusinessDispatchPlanExecutionRecord record) {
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
        .setExecutionMemberId(entity.getExecutionMemberId())
        .setDispatchPlanType(DispatchPlanType.valueOf(entity.getDispatchPlanType()))
        .setDispatchRemaining(entity.getDispatchRemaining());
  }
}
