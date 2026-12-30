/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.sink.rdbms.handler;

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.USER_TASK;
import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.USER_TASK_CANDIDATE;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskCandidateDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.JsonValues;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.util.List;
import java.util.Set;

/**
 * 用户任务：创建保存全量行（值自带 {@code start_time}），认领/转办/完成等事件只更新可变列；候选人序列化为 JSON 列。 代办人
 * id（delegate_user_id）随创建与后续事件同步：代办完成为实际办理人，设置代办人命令的事件同样走更新。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class UserTaskRecordHandler implements RecordModelHandler {

  private static final Set<ValueLifeCycle> EXPORTABLE =
      Set.of(
          UserTaskLifeCycle.CREATED,
          UserTaskLifeCycle.UPDATED,
          UserTaskLifeCycle.UPDATING,
          UserTaskLifeCycle.ASSIGNEE,
          UserTaskLifeCycle.CLAIM,
          UserTaskLifeCycle.UNCLAIM,
          UserTaskLifeCycle.OWN,
          UserTaskLifeCycle.RESOLVE,
          UserTaskLifeCycle.DELEGATE,
          UserTaskLifeCycle.DELEGATE_USER,
          UserTaskLifeCycle.COMPLETING,
          UserTaskLifeCycle.COMPLETED,
          UserTaskLifeCycle.CANCELED,
          UserTaskLifeCycle.TERMINATED);

  @Override
  public ValueType valueType() {
    return ValueType.USER_TASK;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return EXPORTABLE.contains(lifecycle);
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final UserTaskRecordValue value = (UserTaskRecordValue) record.getValue();
    final boolean isCreated = record.getValueState() == UserTaskLifeCycle.CREATED;
    if (isCreated) {
      final var model = new UserTaskDbModel();
      model.setTaskId(value.getTaskId());
      model.setActivityInstanceId(value.getActivityInstanceId());
      model.setProcessInstanceId(value.getProcessInstanceId());
      model.setBusinessKey(value.getBusinessKey());
      model.setProcessDefinitionId(value.getProcessDefinitionId());
      model.setDefinitionKey(value.getProcessDefinitionKey());
      model.setTaskDefinitionKey(value.getTaskDefinitionKey());
      model.setTaskName(value.getTaskDefinitionName());
      model.setAssignee(value.getAssignee());
      model.setOwner(value.getOwner());
      model.setDelegateUserId(value.getDelegateUserId());
      model.setPriority(value.getPriority());
      model.setDueTime(RecordModelHandler.at(value.getDueDate()));
      model.setFollowUpTime(RecordModelHandler.at(value.getFollowUpDate()));
      model.setState(nameOf(value.getState()));
      model.setStartTime(RecordModelHandler.at(value.getStartTime()));
      model.setEndTime(RecordModelHandler.at(value.getEndTime()));
      model.setDuration(durationOf(value.getEndTime(), value.getDuration()));
      model.setRevision(value.getRev());
      model.setShardId(record.getShardId());
      fillAddSign(model, value);
      buffer.offer(RowChange.insert(USER_TASK, List.of(value.getTaskId()), model));
      offerCandidates(buffer, value, record.getShardId(), false);
      return;
    }
    final var model = new UserTaskDbModel();
    model.setTaskId(value.getTaskId());
    model.setAssignee(value.getAssignee());
    model.setOwner(value.getOwner());
    model.setDelegateUserId(value.getDelegateUserId());
    model.setPriority(value.getPriority());
    model.setDueTime(RecordModelHandler.at(value.getDueDate()));
    model.setFollowUpTime(RecordModelHandler.at(value.getFollowUpDate()));
    model.setState(nameOf(value.getState()));
    model.setEndTime(RecordModelHandler.at(value.getEndTime()));
    model.setDuration(durationOf(value.getEndTime(), value.getDuration()));
    model.setRevision(value.getRev());
    fillAddSign(model, value);
    buffer.offer(RowChange.update(USER_TASK, List.of(value.getTaskId()), model));
    // 仅任务属性更新（UPDATING/UPDATED）可能变更候选人/候选组；认领、完成、终止、取消等状态流转不改动候选集合，跳过无效全任务 DELETE
    if (record.getValueState() == UserTaskLifeCycle.UPDATING
        || record.getValueState() == UserTaskLifeCycle.UPDATED) {
      offerCandidates(buffer, value, record.getShardId(), true);
    }
  }

  /**
   * 候选链接刷新：创建事件不可能有历史候选行，跳过无效 {@code DELETE}（仅在有候选人时幂等插入）；后续事件先按 task_id 清空再落当前候选集， 保证清空候选人语义收敛正确。
   */
  private static void offerCandidates(
      final ChangeBuffer buffer,
      final UserTaskRecordValue value,
      final int shardId,
      final boolean deleteExisting) {
    final long taskId = value.getTaskId();
    if (deleteExisting) {
      buffer.offer(RowChange.deleteByColumn(USER_TASK_CANDIDATE, "task_id", taskId));
    }
    final long instanceId = value.getProcessInstanceId();
    if (value.getCandidateUsers() != null) {
      for (final String user : value.getCandidateUsers()) {
        if (user == null || user.isBlank()) {
          continue;
        }
        buffer.offer(
            RowChange.insert(
                USER_TASK_CANDIDATE,
                List.of(taskId, "USER", user),
                candidateRow(taskId, instanceId, "USER", user, shardId)));
      }
    }
    if (value.getCandidateGroups() != null) {
      for (final String group : value.getCandidateGroups()) {
        if (group == null || group.isBlank()) {
          continue;
        }
        buffer.offer(
            RowChange.insert(
                USER_TASK_CANDIDATE,
                List.of(taskId, "GROUP", group),
                candidateRow(taskId, instanceId, "GROUP", group, shardId)));
      }
    }
  }

  private static UserTaskCandidateDbModel candidateRow(
      final long taskId,
      final long instanceId,
      final String type,
      final String candidateValue,
      final int shardId) {
    final var row = new UserTaskCandidateDbModel();
    row.setTaskId(taskId);
    row.setProcessInstanceId(instanceId);
    row.setCandidateType(type);
    row.setCandidateValue(candidateValue);
    row.setShardId(shardId);
    return row;
  }

  /** 加签字段：主从引用/计数/名单（列表列 JSON），随创建与后续 UPDATING 事件同步 */
  private static void fillAddSign(final UserTaskDbModel model, final UserTaskRecordValue value) {
    model.setAddSignRole(nameOf(value.getAddSignRole()));
    model.setRootActivityInstanceId(
        value.getRootActivityInstanceId() > 0 ? value.getRootActivityInstanceId() : null);
    model.setAddSignPhase(nameOf(value.getAddSignPhase()));
    model.setAddSignMode(nameOf(value.getAddSignMode()));
    model.setAddSignCount(value.getAddSignCount());
    model.setAddSignDepth(value.getAddSignDepth() > 0 ? value.getAddSignDepth() : null);
    model.setAddSignAllowed(value.isAddSignAllowed());
    model.setRemainingAssignees(JsonValues.toJson(value.getRemainingAssignees()));
    model.setAfterSignAssignees(JsonValues.toJson(value.getAfterSignAssignees()));
  }

  private static String nameOf(final Enum<?> state) {
    return state == null ? null : state.name();
  }

  private static Long durationOf(final long endTime, final long duration) {
    return endTime > 0 && duration >= 0 ? duration : null;
  }
}
