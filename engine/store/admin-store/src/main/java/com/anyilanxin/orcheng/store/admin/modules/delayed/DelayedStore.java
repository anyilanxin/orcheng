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
package com.anyilanxin.orcheng.store.admin.modules.delayed;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed.DelayedRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.delayed.entity.DelayedRecordEntity;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 延迟调度域（delayed_record 表 + idx_delayed_due 到期索引）：到期前逐条访问、首条未消费截止。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class DelayedStore {
  private static final String COLUMNS =
      "delayed_id, partition_type, due_date, delayed_type, dispatch_plan_id, "
          + "dispatch_plan_execution_id";
  private static final String SELECT_BY_ID =
      "SELECT " + COLUMNS + " FROM delayed_record WHERE delayed_id = ?";
  private static final String SELECT_ORDERED =
      "SELECT " + COLUMNS + " FROM delayed_record ORDER BY due_date, delayed_id";
  private static final String UPSERT =
      "INSERT INTO delayed_record("
          + COLUMNS
          + ") VALUES(?, ?, ?, ?, ?, ?) "
          + "ON CONFLICT(delayed_id) DO UPDATE SET partition_type = excluded.partition_type, "
          + "due_date = excluded.due_date, delayed_type = excluded.delayed_type, "
          + "dispatch_plan_id = excluded.dispatch_plan_id, "
          + "dispatch_plan_execution_id = excluded.dispatch_plan_execution_id";
  private static final String DELETE = "DELETE FROM delayed_record WHERE delayed_id = ?";

  private final JdbcTemplate jdbc;
  private final JdbcTemplate readJdbc;
  private final Object readLock;

  public DelayedStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
    this.readJdbc = store.readJdbc();
    this.readLock = store.readLock();
  }

  /** 到期访问器：返回 true 表示已消费（继续下一条），false 表示未消费（停止扫描）。 */
  public interface DispatchDelayVisitor {
    boolean visit(DelayedRecord record);
  }

  public void save(final long key, final DelayedRecord record) {
    final var entity = entityFrom(key, record);
    jdbc.update(
        UPSERT,
        entity.getDelayedId(),
        entity.getPartitionType(),
        entity.getDueDate(),
        entity.getDelayedType(),
        entity.getDispatchPlanId(),
        entity.getDispatchPlanExecutionId());
  }

  public void delete(final long key, final DelayedRecord record) {
    jdbc.update(DELETE, key);
  }

  public DelayedRecord getDispatchDelayed(final long delayedId) {
    final List<DelayedRecordEntity> entities =
        jdbc.query(SELECT_BY_ID, DelayedStore::mapRow, delayedId);
    return entities.isEmpty() ? null : toRecord(entities.getFirst());
  }

  /**
   * 到期扫描：按（due_date, delayed_id）升序访问到期记录（due_date &le; timestamp），访问器未消费即停。
   *
   * @return 下一未消费到期时间；全部消费完返回 -1
   */
  public long processDelayBefore(final long timestamp, final DispatchDelayVisitor delayVisitor) {
    long nextDueDate = -1L;
    final List<DelayedRecordEntity> entities;
    synchronized (readLock) {
      entities = readJdbc.query(SELECT_ORDERED, DelayedStore::mapRow);
    }
    for (final DelayedRecordEntity entity : entities) {
      if (entity.getDueDate() <= timestamp) {
        if (!delayVisitor.visit(toRecord(entity))) {
          nextDueDate = entity.getDueDate();
          break;
        }
      } else {
        nextDueDate = entity.getDueDate();
        break;
      }
    }
    return nextDueDate;
  }

  private static DelayedRecordEntity entityFrom(final long key, final DelayedRecord record) {
    final var entity = new DelayedRecordEntity();
    entity.setDelayedId(key);
    entity.setPartitionType(record.getPartitionType().name());
    entity.setDueDate(record.getDueDate());
    entity.setDelayedType(record.getDelayedType().name());
    entity.setDispatchPlanId(record.getDispatchPlanId());
    entity.setDispatchPlanExecutionId(record.getDispatchPlanExecutionId());
    return entity;
  }

  private static DelayedRecordEntity mapRow(final java.sql.ResultSet rs, final int rowNum)
      throws java.sql.SQLException {
    final var entity = new DelayedRecordEntity();
    entity.setDelayedId(rs.getLong("delayed_id"));
    entity.setPartitionType(rs.getString("partition_type"));
    entity.setDueDate(rs.getLong("due_date"));
    entity.setDelayedType(rs.getString("delayed_type"));
    entity.setDispatchPlanId(rs.getLong("dispatch_plan_id"));
    entity.setDispatchPlanExecutionId(rs.getLong("dispatch_plan_execution_id"));
    return entity;
  }

  private static DelayedRecord toRecord(final DelayedRecordEntity entity) {
    return new DelayedRecord()
        .setDelayedId(entity.getDelayedId())
        .setPartitionType(PartitionType.valueOf(entity.getPartitionType()))
        .setDueDate(entity.getDueDate())
        .setDelayedType(DelayedType.valueOf(entity.getDelayedType()))
        .setDispatchPlanId(entity.getDispatchPlanId())
        .setDispatchPlanExecutionId(entity.getDispatchPlanExecutionId());
  }
}
