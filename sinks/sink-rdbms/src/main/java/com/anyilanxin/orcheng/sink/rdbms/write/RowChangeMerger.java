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
package com.anyilanxin.orcheng.sink.rdbms.write;

import com.anyilanxin.orcheng.sink.rdbms.mapper.TableSpec;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import com.anyilanxin.orcheng.sink.rdbms.model.ActivityInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.CompensationSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ConditionalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.IncidentDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.JobDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.MessageSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.SignalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.TimerDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.VariableDbModel;

/**
 * 窗口内终态折叠合并器：将同主键后续 {@code UPDATE}（或重复 {@code INSERT}）的可变列直接合入已有 {@code INSERT} 模型， 与各表 mapper XML
 * 的 {@code <update>} 列集合严格 1:1 对齐，绝不覆盖 {@code start_time} / {@code created_time} 等创建期列。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class RowChangeMerger {

  private RowChangeMerger() {}

  static boolean mergeIntoInsert(
      final Object targetInsert, final Object incoming, final TableSpec table) {
    if (table == Tables.PROCESS_DEFINITION) {
      final var t = (ProcessDefinitionDbModel) targetInsert;
      final var s = (ProcessDefinitionDbModel) incoming;
      t.setState(s.getState());
      if (s.getStarterEvents() != null) {
        t.setStarterEvents(s.getStarterEvents());
      }
      return true;
    }
    if (table == Tables.PROCESS_INSTANCE) {
      final var t = (ProcessInstanceDbModel) targetInsert;
      final var s = (ProcessInstanceDbModel) incoming;
      t.setState(s.getState());
      t.setEndTime(s.getEndTime());
      t.setDuration(s.getDuration());
      t.setStartUser(s.getStartUser());
      t.setDelegateUserId(s.getDelegateUserId());
      t.setRevision(s.getRevision());
      return true;
    }
    if (table == Tables.ACTIVITY_INSTANCE) {
      final var t = (ActivityInstanceDbModel) targetInsert;
      final var s = (ActivityInstanceDbModel) incoming;
      t.setTaskId(s.getTaskId());
      t.setAssignee(s.getAssignee());
      t.setState(s.getState());
      t.setIncidentId(s.getIncidentId());
      t.setEndTime(s.getEndTime());
      t.setDuration(s.getDuration());
      t.setRevision(s.getRevision());
      t.setAddSignState(s.getAddSignState());
      return true;
    }
    if (table == Tables.VARIABLE) {
      final var t = (VariableDbModel) targetInsert;
      final var s = (VariableDbModel) incoming;
      t.setValueJson(s.getValueJson());
      t.setRevision(s.getRevision());
      return true;
    }
    if (table == Tables.USER_TASK) {
      final var t = (UserTaskDbModel) targetInsert;
      final var s = (UserTaskDbModel) incoming;
      t.setAssignee(s.getAssignee());
      t.setOwner(s.getOwner());
      t.setDelegateUserId(s.getDelegateUserId());
      t.setPriority(s.getPriority());
      t.setDueTime(s.getDueTime());
      t.setFollowUpTime(s.getFollowUpTime());
      t.setState(s.getState());
      t.setEndTime(s.getEndTime());
      t.setDuration(s.getDuration());
      t.setRevision(s.getRevision());
      t.setAddSignRole(s.getAddSignRole());
      t.setRootActivityInstanceId(s.getRootActivityInstanceId());
      t.setAddSignPhase(s.getAddSignPhase());
      t.setAddSignMode(s.getAddSignMode());
      t.setAddSignCount(s.getAddSignCount());
      t.setAddSignDepth(s.getAddSignDepth());
      t.setAddSignAllowed(s.getAddSignAllowed());
      t.setRemainingAssignees(s.getRemainingAssignees());
      t.setAfterSignAssignees(s.getAfterSignAssignees());
      return true;
    }
    if (table == Tables.JOB) {
      final var t = (JobDbModel) targetInsert;
      final var s = (JobDbModel) incoming;
      if (s.isActivationOnly()) {
        t.setState(s.getState());
        t.setLockOwner(s.getLockOwner());
        t.setLockExpireTime(s.getLockExpireTime());
        return true;
      }
      t.setActivationOnly(false);
      t.setState(s.getState());
      t.setRetries(s.getRetries());
      t.setRetryBackoff(s.getRetryBackoff());
      t.setPriority(s.getPriority());
      t.setDueTime(s.getDueTime());
      t.setLockOwner(s.getLockOwner());
      t.setLockExpireTime(s.getLockExpireTime());
      t.setDeniedReason(s.getDeniedReason());
      t.setIncidentId(s.getIncidentId());
      t.setEndTime(s.getEndTime());
      t.setDuration(s.getDuration());
      t.setVariablesJson(s.getVariablesJson());
      t.setLocalVariablesJson(s.getLocalVariablesJson());
      t.setRevision(s.getRevision());
      return true;
    }
    if (table == Tables.INCIDENT) {
      final var t = (IncidentDbModel) targetInsert;
      final var s = (IncidentDbModel) incoming;
      t.setState(s.getState());
      t.setResolvedTime(s.getResolvedTime());
      return true;
    }
    if (table == Tables.TIMER) {
      final var t = (TimerDbModel) targetInsert;
      final var s = (TimerDbModel) incoming;
      t.setDueTime(s.getDueTime());
      t.setRepetitions(s.getRepetitions());
      t.setState(s.getState());
      return true;
    }
    if (table == Tables.MESSAGE_SUBSCRIPTION) {
      final var t = (MessageSubscriptionDbModel) targetInsert;
      final var s = (MessageSubscriptionDbModel) incoming;
      t.setState(s.getState());
      if (s.getCorrelationActivityInstanceId() != null) {
        t.setCorrelationActivityInstanceId(s.getCorrelationActivityInstanceId());
      }
      if (s.getCorrelationProcessInstanceId() != null) {
        t.setCorrelationProcessInstanceId(s.getCorrelationProcessInstanceId());
      }
      return true;
    }
    if (table == Tables.SIGNAL_SUBSCRIPTION) {
      final var t = (SignalSubscriptionDbModel) targetInsert;
      final var s = (SignalSubscriptionDbModel) incoming;
      t.setState(s.getState());
      return true;
    }
    if (table == Tables.CONDITIONAL_SUBSCRIPTION) {
      final var t = (ConditionalSubscriptionDbModel) targetInsert;
      final var s = (ConditionalSubscriptionDbModel) incoming;
      t.setState(s.getState());
      if (s.getLastEvaluated() != null) {
        t.setLastEvaluated(s.getLastEvaluated());
      }
      return true;
    }
    if (table == Tables.COMPENSATION_SUBSCRIPTION) {
      final var t = (CompensationSubscriptionDbModel) targetInsert;
      final var s = (CompensationSubscriptionDbModel) incoming;
      t.setState(s.getState());
      if (s.getThrowActivityInstanceId() != null) {
        t.setThrowActivityInstanceId(s.getThrowActivityInstanceId());
      }
      if (s.getCompensationActivityInstanceId() != null) {
        t.setCompensationActivityInstanceId(s.getCompensationActivityInstanceId());
      }
      if (s.getWaitForCompletion() != null) {
        t.setWaitForCompletion(s.getWaitForCompletion());
      }
      if (s.getCancelRollback() != null) {
        t.setCancelRollback(s.getCancelRollback());
      }
      if (s.getVariablesJson() != null) {
        t.setVariablesJson(s.getVariablesJson());
      }
      return true;
    }
    return false;
  }
}
