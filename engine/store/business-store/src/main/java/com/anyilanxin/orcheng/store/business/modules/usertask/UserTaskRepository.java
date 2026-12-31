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
package com.anyilanxin.orcheng.store.business.modules.usertask;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.AddSignRole;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.core.types.NilType;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.record.UserTaskRecordEntity;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

/**
 * 用户任务域仓储实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class UserTaskRepository implements MutableUserTaskRepository, RockShardDataSplit {
  private final LongType taskIdDbKey;
  private final UserTaskRecordEntity entityDbValue;
  private final UserTaskRecord recordBuffer;
  private final ColumnFamily<LongType, UserTaskRecordEntity> userTaskColumnFamily;

  /** 加签组员关联：组活动实例 id → 加签任务 id（前缀扫描收集组名下加签任务） */
  private final LongType groupActivityInstanceIdDbKey;

  private final CompositeKeyType<LongType, LongType> addSignCorrelationDbCompositeKey;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      addSignCorrelationColumnFamily;
  private final MutableBusinessStatsRepository stats;

  public UserTaskRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    this(db, transaction, splitRegister, new BusinessStatsRepository(db, transaction));
  }

  public UserTaskRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    splitRegister.register(this);
    taskIdDbKey = new LongType();
    entityDbValue = new UserTaskRecordEntity();
    recordBuffer = new UserTaskRecord();
    userTaskColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.USER_TASK, transaction, taskIdDbKey, entityDbValue);
    groupActivityInstanceIdDbKey = new LongType();
    addSignCorrelationDbCompositeKey =
        new CompositeKeyType<>(groupActivityInstanceIdDbKey, taskIdDbKey);
    addSignCorrelationColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.ADD_SIGN_CORRELATION,
            transaction,
            addSignCorrelationDbCompositeKey,
            NilType.INSTANCE);
  }

  @Override
  public void delete(final long taskId) {
    taskIdDbKey.wrapLong(taskId);
    entityDbValue.reset();
    if (userTaskColumnFamily.get(taskIdDbKey) != null) {
      final UserTaskState oldState = entityDbValue.getState();
      if (entityDbValue.getAddSignRole() == AddSignRole.ADD_SIGN) {
        groupActivityInstanceIdDbKey.wrapLong(entityDbValue.getActivityInstanceId());
        addSignCorrelationColumnFamily.delete(addSignCorrelationDbCompositeKey);
      }
      userTaskColumnFamily.delete(taskIdDbKey);
      stats.onDelete(Protocol.decodeShardId(taskId), BusinessStatsDomain.USER_TASK_ACTIVE, oldState);
    }
  }

  @Override
  public void save(final long taskId, final UserTaskRecord record) {
    taskIdDbKey.wrapLong(taskId);
    entityDbValue.reset();
    final UserTaskRecordEntity existing = userTaskColumnFamily.get(taskIdDbKey);
    final UserTaskState oldState = existing != null ? existing.getState() : null;
    entityDbValue.reset();
    entityDbValue.wrap(record);
    userTaskColumnFamily.put(taskIdDbKey, entityDbValue);
    saveAddSignCorrelation(record);
    final int shardId = Protocol.decodeShardId(taskId);
    if (existing == null) {
      stats.onInsert(shardId, BusinessStatsDomain.USER_TASK_ACTIVE, record.getState());
    } else {
      stats.onStateChange(
          shardId, BusinessStatsDomain.USER_TASK_ACTIVE, oldState, record.getState());
    }
  }

  /** 加签任务落组员关联（组活动实例 id>0 且角色为加签任务时，键=任务自身活动实例即组实例） */
  private void saveAddSignCorrelation(final UserTaskRecord record) {
    if (record.getAddSignRole() == AddSignRole.ADD_SIGN && record.getActivityInstanceId() > 0) {
      groupActivityInstanceIdDbKey.wrapLong(record.getActivityInstanceId());
      addSignCorrelationColumnFamily.put(addSignCorrelationDbCompositeKey, NilType.INSTANCE);
    }
  }

  @Override
  public List<UserTaskRecord> getAddSignTasks(final long groupActivityInstanceId) {
    groupActivityInstanceIdDbKey.wrapLong(groupActivityInstanceId);
    final List<UserTaskRecord> tasks = new ArrayList<>();
    addSignCorrelationColumnFamily.whileEqualPrefix(
        groupActivityInstanceIdDbKey,
        (_, _) -> {
          entityDbValue.reset();
          if (userTaskColumnFamily.get(taskIdDbKey) != null) {
            // 每条独立实例：共享 recordBuffer 会让列表全部坍缩为最后一条
            tasks.add(entityDbValue.unwrap(new UserTaskRecord()));
          }
          return true;
        });
    return tasks;
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    userTaskColumnFamily.forEach((_, _) -> {
      if (check(taskIdDbKey.getValue(), shardId)) {
        visitor.visit(
            writeKey(taskIdDbKey, BusinessRepositoryColumnFamilies.USER_TASK),
            writeValue(entityDbValue));
        // 加签任务同步发射组员关联条目（与 save/delete 对称）
        if (entityDbValue.getAddSignRole() == AddSignRole.ADD_SIGN
            && entityDbValue.getActivityInstanceId() > 0) {
          groupActivityInstanceIdDbKey.wrapLong(entityDbValue.getActivityInstanceId());
          visitor.visit(
              writeKey(
                  addSignCorrelationDbCompositeKey,
                  BusinessRepositoryColumnFamilies.ADD_SIGN_CORRELATION),
              writeValue(NilType.INSTANCE));
        }
      }
    });
  }

  @Override
  public void update(final long taskId, final UserTaskRecord record) {
    taskIdDbKey.wrapLong(taskId);
    entityDbValue.reset();
    final UserTaskRecordEntity existing = userTaskColumnFamily.get(taskIdDbKey);
    final UserTaskState oldState = existing != null ? existing.getState() : null;
    entityDbValue.reset();
    entityDbValue.wrap(record);
    userTaskColumnFamily.put(taskIdDbKey, entityDbValue);
    final int shardId = Protocol.decodeShardId(taskId);
    if (existing == null) {
      stats.onInsert(shardId, BusinessStatsDomain.USER_TASK_ACTIVE, record.getState());
    } else {
      stats.onStateChange(
          shardId, BusinessStatsDomain.USER_TASK_ACTIVE, oldState, record.getState());
    }
  }

  @Override
  public UserTaskRecord getRecord(final long taskId) {
    taskIdDbKey.wrapLong(taskId);
    entityDbValue.reset();
    if (userTaskColumnFamily.get(taskIdDbKey) != null) {
      return entityDbValue.unwrap(recordBuffer);
    }
    return null;
  }

  @Override
  public void whileRecordReverse(
      final long startAfterId, final BiFunction<Long, UserTaskRecord, Boolean> callback) {
    if (startAfterId > 0) {
      taskIdDbKey.wrapLong(startAfterId);
      userTaskColumnFamily.whileTrueReverse(
          taskIdDbKey, (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      userTaskColumnFamily.whileTrueReverse(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }
}
