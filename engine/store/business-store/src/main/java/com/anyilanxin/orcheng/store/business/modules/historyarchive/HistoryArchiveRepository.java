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
package com.anyilanxin.orcheng.store.business.modules.historyarchive;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.ShardDataSplit.DataVisitor;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.BufferViewType;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.core.types.NilType;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;

/**
 * 历史归档域仓储实现（5 个独立虚拟列族，均位于 {@code HISTORY_COLUMN_FAMILY} 物理列族下）。
 *
 * <ul>
 *   <li>{@code HISTORY_ARCHIVE_PROCESS_INSTANCE}：{@code ~processInstanceId} → 实例终态帧（全局倒序分页与单查）
 *   <li>{@code HISTORY_ARCHIVE_USER_TASK}：{@code ~taskId} → 任务终态帧（全局倒序分页与单查）
 *   <li>{@code HISTORY_ARCHIVE_PROCESS_USER_TASK}：{@code (processInstanceId, taskId)} → 空（唯一关联列族）
 *   <li>{@code HISTORY_ARCHIVE_ACTIVITY_INSTANCE}：{@code (processInstanceId, activityInstanceId)} →
 *       活动终态帧（前缀扫与清理驱动）
 *   <li>{@code HISTORY_ARCHIVE_VARIABLE}：{@code ~scopeId} → 变量快照帧（无关联列族，随实例/活动/任务清理顺手删除）
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class HistoryArchiveRepository
    implements MutableHistoryArchiveRepository, RockShardDataSplit {
  /** 1. 流程实例主列族：key = ~processInstanceId */
  private final LongType processInstanceIdKey;

  private final BufferViewType processInstanceFrameValue;
  private final ColumnFamily<LongType, BufferViewType> processInstanceColumnFamily;

  /** 2. 用户任务主列族：key = ~taskId */
  private final LongType userTaskIdKey;

  private final BufferViewType userTaskFrameValue;
  private final ColumnFamily<LongType, BufferViewType> userTaskColumnFamily;

  /** 3. 实例-用户任务关联列族：key = (processInstanceId, taskId)，value = 空 */
  private final LongType processUserTaskInstanceIdKey;

  private final LongType processUserTaskTaskIdKey;
  private final CompositeKeyType<LongType, LongType> processUserTaskKey;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, NilType>
      processUserTaskColumnFamily;

  /** 4. 活动实例列族：key = (processInstanceId, activityInstanceId) */
  private final LongType activityInstanceProcessIdKey;

  private final LongType activityInstanceIdKey;
  private final CompositeKeyType<LongType, LongType> activityInstanceKey;
  private final BufferViewType activityFrameValue;
  private final ColumnFamily<CompositeKeyType<LongType, LongType>, BufferViewType>
      activityColumnFamily;

  /** 5. 变量列族：key = ~scopeId（与活跃 VARIABLE 同构） */
  private final LongType variableScopeIdKey;

  private final BufferViewType variableFrameValue;
  private final ColumnFamily<LongType, BufferViewType> variableColumnFamily;

  /** 归档帧编码中间缓冲（Record 透传编码写入列族前先落此缓冲） */
  private final ExpandableArrayBuffer frameBuffer = new ExpandableArrayBuffer(2048);

  // 各实体类型解码复用缓冲（迭代/单查共用，跨调用覆写）
  private final ProcessInstanceRecord processInstanceRecordBuffer = new ProcessInstanceRecord();
  private final ActivityInstanceRecord activityInstanceRecordBuffer = new ActivityInstanceRecord();
  private final UserTaskRecord userTaskRecordBuffer = new UserTaskRecord();
  private final VariableRecord variableRecordBuffer = new VariableRecord();
  private final MutableBusinessStatsRepository stats;

  public HistoryArchiveRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    this(db, transaction, splitRegister, new BusinessStatsRepository(db, transaction));
  }

  public HistoryArchiveRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    splitRegister.register(this);

    processInstanceIdKey = new LongType();
    processInstanceFrameValue = new BufferViewType();
    processInstanceColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_PROCESS_INSTANCE,
            transaction,
            processInstanceIdKey,
            processInstanceFrameValue);

    userTaskIdKey = new LongType();
    userTaskFrameValue = new BufferViewType();
    userTaskColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_USER_TASK,
            transaction,
            userTaskIdKey,
            userTaskFrameValue);

    processUserTaskInstanceIdKey = new LongType();
    processUserTaskTaskIdKey = new LongType();
    processUserTaskKey =
        new CompositeKeyType<>(processUserTaskInstanceIdKey, processUserTaskTaskIdKey);
    processUserTaskColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_PROCESS_USER_TASK,
            transaction,
            processUserTaskKey,
            NilType.INSTANCE);

    activityInstanceProcessIdKey = new LongType();
    activityInstanceIdKey = new LongType();
    activityInstanceKey =
        new CompositeKeyType<>(activityInstanceProcessIdKey, activityInstanceIdKey);
    activityFrameValue = new BufferViewType();
    activityColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_ACTIVITY_INSTANCE,
            transaction,
            activityInstanceKey,
            activityFrameValue);

    variableScopeIdKey = new LongType();
    variableFrameValue = new BufferViewType();
    variableColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_VARIABLE,
            transaction,
            variableScopeIdKey,
            variableFrameValue);
  }

  @Override
  public void saveProcessInstance(
      final long processInstanceId, final ProcessInstanceRecord record) {
    processInstanceIdKey.wrapLong(~processInstanceId);
    final BufferViewType existingFrame = processInstanceColumnFamily.get(processInstanceIdKey);
    final ProcessInstanceState oldState =
        existingFrame != null
            ? decodeFrame(existingFrame, processInstanceRecordBuffer).getState()
            : null;
    writeFrame(record, processInstanceFrameValue);
    processInstanceColumnFamily.put(processInstanceIdKey, processInstanceFrameValue);
    final int shardId = Protocol.decodeShardId(processInstanceId);
    if (existingFrame == null) {
      stats.onInsert(shardId, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, record.getState());
    } else {
      stats.onStateChange(
          shardId, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, oldState, record.getState());
    }
  }

  @Override
  public void saveActivityInstance(
      final long processInstanceId, final ActivityInstanceRecord record) {
    activityInstanceProcessIdKey.wrapLong(processInstanceId);
    activityInstanceIdKey.wrapLong(record.getActivityInstanceId());
    writeFrame(record, activityFrameValue);
    activityColumnFamily.put(activityInstanceKey, activityFrameValue);
  }

  @Override
  public void saveUserTask(final long processInstanceId, final UserTaskRecord record) {
    final long taskId = record.getTaskId();
    userTaskIdKey.wrapLong(~taskId);
    final BufferViewType existingFrame = userTaskColumnFamily.get(userTaskIdKey);
    final UserTaskState oldState =
        existingFrame != null ? decodeFrame(existingFrame, userTaskRecordBuffer).getState() : null;
    writeFrame(record, userTaskFrameValue);
    userTaskColumnFamily.put(userTaskIdKey, userTaskFrameValue);
    final int shardId = Protocol.decodeShardId(taskId);
    if (existingFrame == null) {
      stats.onInsert(shardId, BusinessStatsDomain.USER_TASK_HISTORY, record.getState());
    } else {
      stats.onStateChange(
          shardId, BusinessStatsDomain.USER_TASK_HISTORY, oldState, record.getState());
    }
    if (processInstanceId > 0) {
      processUserTaskInstanceIdKey.wrapLong(processInstanceId);
      processUserTaskTaskIdKey.wrapLong(taskId);
      processUserTaskColumnFamily.put(processUserTaskKey, NilType.INSTANCE);
    }
  }

  @Override
  public void saveVariable(final VariableRecord record) {
    variableScopeIdKey.wrapLong(~record.getScopId());
    writeFrame(record, variableFrameValue);
    variableColumnFamily.put(variableScopeIdKey, variableFrameValue);
  }

  @Override
  public void deleteByInstance(final long processInstanceId) {
    // 1. 删流程实例级变量（判存在再删，避免写无意义 RocksDB 墓碑）
    deleteVariableIfExists(processInstanceId);

    // 2. 删活动实例并顺手清理对应活动作用域变量（先收集再删，避免边迭代边删）
    activityInstanceProcessIdKey.wrapLong(processInstanceId);
    final List<Long> activityIds = new ArrayList<>();
    activityColumnFamily.whileEqualPrefix(
        activityInstanceProcessIdKey,
        (key, _) -> {
          activityIds.add(key.getSecond().getValue());
          return true;
        });
    for (final long activityId : activityIds) {
      activityInstanceProcessIdKey.wrapLong(processInstanceId);
      activityInstanceIdKey.wrapLong(activityId);
      activityColumnFamily.delete(activityInstanceKey);
      deleteVariableIfExists(activityId);
    }

    // 3. 删用户任务关联与任务主行，顺手清理可能存在的任务级独立作用域变量
    processUserTaskInstanceIdKey.wrapLong(processInstanceId);
    final List<Long> taskIds = new ArrayList<>();
    processUserTaskColumnFamily.whileEqualPrefix(
        processUserTaskInstanceIdKey,
        (key, _) -> {
          taskIds.add(key.getSecond().getValue());
          return true;
        });
    for (final long taskId : taskIds) {
      processUserTaskInstanceIdKey.wrapLong(processInstanceId);
      processUserTaskTaskIdKey.wrapLong(taskId);
      processUserTaskColumnFamily.delete(processUserTaskKey);
      userTaskIdKey.wrapLong(~taskId);
      final BufferViewType taskFrame = userTaskColumnFamily.get(userTaskIdKey);
      if (taskFrame != null) {
        final UserTaskState oldState = decodeFrame(taskFrame, userTaskRecordBuffer).getState();
        userTaskColumnFamily.delete(userTaskIdKey);
        stats.onDelete(
            Protocol.decodeShardId(taskId), BusinessStatsDomain.USER_TASK_HISTORY, oldState);
      }
      deleteVariableIfExists(taskId);
    }

    // 4. 最后删流程实例头（保证单事务原子语义）
    processInstanceIdKey.wrapLong(~processInstanceId);
    final BufferViewType piFrame = processInstanceColumnFamily.get(processInstanceIdKey);
    if (piFrame != null) {
      final ProcessInstanceState oldState =
          decodeFrame(piFrame, processInstanceRecordBuffer).getState();
      processInstanceColumnFamily.delete(processInstanceIdKey);
      stats.onDelete(
          Protocol.decodeShardId(processInstanceId),
          BusinessStatsDomain.PROCESS_INSTANCE_HISTORY,
          oldState);
    }
  }

  @Override
  public void whileInstanceReverse(
      final long startAfterInstanceId,
      final BiFunction<Long, ProcessInstanceRecord, Boolean> callback) {
    if (startAfterInstanceId > 0) {
      // 存储键 ~id 升序遍历即实例 id 降序；从严格后继（~id + 1）起步
      processInstanceIdKey.wrapLong(~startAfterInstanceId + 1);
      processInstanceColumnFamily.whileTrue(
          processInstanceIdKey,
          (key, value) ->
              callback.apply(~key.getValue(), decodeFrame(value, processInstanceRecordBuffer)));
    } else {
      processInstanceColumnFamily.whileTrue((key, value) ->
          callback.apply(~key.getValue(), decodeFrame(value, processInstanceRecordBuffer)));
    }
  }

  @Override
  public ProcessInstanceRecord getProcessInstance(final long processInstanceId) {
    processInstanceIdKey.wrapLong(~processInstanceId);
    final BufferViewType frame = processInstanceColumnFamily.get(processInstanceIdKey);
    if (frame != null) {
      return decodeFrame(frame, processInstanceRecordBuffer);
    }
    return null;
  }

  @Override
  public void whileUserTaskReverse(
      final long startAfterTaskId, final BiFunction<Long, UserTaskRecord, Boolean> callback) {
    if (startAfterTaskId > 0) {
      userTaskIdKey.wrapLong(~startAfterTaskId + 1);
      userTaskColumnFamily.whileTrue(
          userTaskIdKey,
          (key, value) ->
              callback.apply(~key.getValue(), decodeFrame(value, userTaskRecordBuffer)));
    } else {
      userTaskColumnFamily.whileTrue((key, value) ->
          callback.apply(~key.getValue(), decodeFrame(value, userTaskRecordBuffer)));
    }
  }

  @Override
  public UserTaskRecord getUserTask(final long taskId) {
    userTaskIdKey.wrapLong(~taskId);
    final BufferViewType frame = userTaskColumnFamily.get(userTaskIdKey);
    if (frame != null) {
      return decodeFrame(frame, userTaskRecordBuffer);
    }
    return null;
  }

  @Override
  public VariableRecord getVariable(final long scopeId) {
    variableScopeIdKey.wrapLong(~scopeId);
    final BufferViewType frame = variableColumnFamily.get(variableScopeIdKey);
    if (frame != null) {
      return decodeFrame(frame, variableRecordBuffer);
    }
    return null;
  }

  @Override
  public void forEachActivityInstance(
      final long processInstanceId, final BiConsumer<Long, ActivityInstanceRecord> consumer) {
    activityInstanceProcessIdKey.wrapLong(processInstanceId);
    activityColumnFamily.whileEqualPrefix(
        activityInstanceProcessIdKey,
        (key, value) -> {
          consumer.accept(
              key.getSecond().getValue(), decodeFrame(value, activityInstanceRecordBuffer));
          return true;
        });
  }

  @Override
  public void forEachUserTask(
      final long processInstanceId, final BiConsumer<Long, UserTaskRecord> consumer) {
    processUserTaskInstanceIdKey.wrapLong(processInstanceId);
    final List<Long> taskIds = new ArrayList<>();
    processUserTaskColumnFamily.whileEqualPrefix(
        processUserTaskInstanceIdKey,
        (key, _) -> {
          taskIds.add(key.getSecond().getValue());
          return true;
        });
    for (final long taskId : taskIds) {
      final UserTaskRecord record = getUserTask(taskId);
      if (record != null) {
        consumer.accept(taskId, record);
      }
    }
  }

  @Override
  public void forEachVariable(
      final long processInstanceId, final BiConsumer<Long, VariableRecord> consumer) {
    // 收集该实例全部作用域 id（实例级 + 已归档活动级 + 已归档任务级），再去变量列族点查回调
    final Set<Long> scopeIds = new LinkedHashSet<>();
    scopeIds.add(processInstanceId);
    activityInstanceProcessIdKey.wrapLong(processInstanceId);
    activityColumnFamily.whileEqualPrefix(
        activityInstanceProcessIdKey,
        (key, _) -> {
          scopeIds.add(key.getSecond().getValue());
          return true;
        });
    processUserTaskInstanceIdKey.wrapLong(processInstanceId);
    processUserTaskColumnFamily.whileEqualPrefix(
        processUserTaskInstanceIdKey,
        (key, _) -> {
          scopeIds.add(key.getSecond().getValue());
          return true;
        });
    for (final long scopeId : scopeIds) {
      final VariableRecord record = getVariable(scopeId);
      if (record != null) {
        consumer.accept(scopeId, record);
      }
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    processInstanceColumnFamily.forEach((key, value) -> {
      if (check(~key.getValue(), shardId)) {
        visitor.visit(
            writeKey(key, BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_PROCESS_INSTANCE),
            writeValue(value));
      }
    });
    userTaskColumnFamily.forEach((key, value) -> {
      if (check(~key.getValue(), shardId)) {
        visitor.visit(
            writeKey(key, BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_USER_TASK),
            writeValue(value));
      }
    });
    processUserTaskColumnFamily.forEach((key, value) -> {
      if (check(key.getFirst().getValue(), shardId)) {
        visitor.visit(
            writeKey(key, BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_PROCESS_USER_TASK),
            writeValue(value));
      }
    });
    activityColumnFamily.forEach((key, value) -> {
      if (check(key.getFirst().getValue(), shardId)) {
        visitor.visit(
            writeKey(key, BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_ACTIVITY_INSTANCE),
            writeValue(value));
      }
    });
    variableColumnFamily.forEach((key, value) -> {
      if (check(~key.getValue(), shardId)) {
        visitor.visit(
            writeKey(key, BusinessRepositoryColumnFamilies.HISTORY_ARCHIVE_VARIABLE),
            writeValue(value));
      }
    });
  }

  private void deleteVariableIfExists(final long scopeId) {
    variableScopeIdKey.wrapLong(~scopeId);
    if (variableColumnFamily.exists(variableScopeIdKey)) {
      variableColumnFamily.delete(variableScopeIdKey);
    }
  }

  /** Record 透传编码为归档帧：写入中间缓冲后以零拷贝视图交给列族 */
  private void writeFrame(final UnifiedRecordValue<?> record, final BufferViewType target) {
    record.write(frameBuffer, 0);
    target.wrapBuffer(frameBuffer, 0, record.getLength());
  }

  /** 归档帧解码为 Record（写入复用缓冲） */
  private <T extends UnifiedRecordValue<T>> T decodeFrame(
      final BufferViewType frame, final T recordBuffer) {
    final DirectBuffer view = frame.getValue();
    recordBuffer.wrap(view, 0, view.capacity());
    return recordBuffer;
  }
}
