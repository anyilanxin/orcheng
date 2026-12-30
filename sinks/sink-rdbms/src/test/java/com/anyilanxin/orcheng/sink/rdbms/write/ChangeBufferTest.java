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

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import com.anyilanxin.orcheng.sink.rdbms.model.ActivityInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.IncidentDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.JobDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.MessageSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.SignalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.TimerDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.VariableDbModel;
import java.sql.Timestamp;
import java.util.List;
import org.junit.jupiter.api.Test;

class ChangeBufferTest {

  @Test
  void shouldKeepOnlyLastUpdatePerKey() {
    final var buffer = new ChangeBuffer();
    buffer.offer(RowChange.update(Tables.USER_TASK, List.of(1L), task(1L, "alice")));
    buffer.offer(RowChange.update(Tables.USER_TASK, List.of(1L), task(1L, "bob")));

    assertThat(buffer.size()).isOne();
    final var change = buffer.view().iterator().next();
    assertThat(change.kind()).isEqualTo(RowChange.Kind.UPDATE);
    assertThat(((UserTaskDbModel) change.model()).getAssignee()).isEqualTo("bob");
  }

  @Test
  void shouldFoldInsertAndUpdateIntoSingleInsert() {
    final var buffer = new ChangeBuffer();
    final var created = task(1L, "alice");
    created.setStartTime(new Timestamp(1000L));
    final var updated = task(1L, "bob");
    updated.setEndTime(new Timestamp(2000L));
    updated.setState("COMPLETED");

    buffer.offer(RowChange.insert(Tables.USER_TASK, List.of(1L), created));
    buffer.offer(RowChange.update(Tables.USER_TASK, List.of(1L), updated));

    final var changes = List.copyOf(buffer.view());
    assertThat(changes).hasSize(1);
    assertThat(changes.get(0).kind()).isEqualTo(RowChange.Kind.INSERT);
    final var merged = (UserTaskDbModel) changes.get(0).model();
    assertThat(merged.getAssignee()).isEqualTo("bob");
    assertThat(merged.getState()).isEqualTo("COMPLETED");
    assertThat(merged.getStartTime()).isEqualTo(new Timestamp(1000L));
    assertThat(merged.getEndTime()).isEqualTo(new Timestamp(2000L));
  }

  @Test
  void shouldFoldDuplicateInsertPreservingInitialStartTime() {
    final var buffer = new ChangeBuffer();
    final var activating = new ProcessInstanceDbModel();
    activating.setProcessInstanceId(10L);
    activating.setState("ACTIVATING");
    activating.setStartTime(new Timestamp(1000L));
    final var activated = new ProcessInstanceDbModel();
    activated.setProcessInstanceId(10L);
    activated.setState("ACTIVATED");
    activated.setStartTime(new Timestamp(5000L));
    activated.setRevision(2);

    buffer.offer(RowChange.insert(Tables.PROCESS_INSTANCE, List.of(10L), activating));
    buffer.offer(RowChange.insert(Tables.PROCESS_INSTANCE, List.of(10L), activated));

    final var changes = List.copyOf(buffer.view());
    assertThat(changes).hasSize(1);
    final var merged = (ProcessInstanceDbModel) changes.get(0).model();
    assertThat(merged.getStartTime()).isEqualTo(new Timestamp(1000L));
    assertThat(merged.getState()).isEqualTo("ACTIVATED");
    assertThat(merged.getRevision()).isEqualTo(2);
  }

  @Test
  void shouldFoldMutableEntitiesWithoutOverwritingCreatedTime() {
    final var buffer = new ChangeBuffer();

    final var ai = new ActivityInstanceDbModel();
    ai.setActivityInstanceId(1L);
    ai.setStartTime(new Timestamp(10L));
    final var aiUp = new ActivityInstanceDbModel();
    aiUp.setActivityInstanceId(1L);
    aiUp.setState("COMPLETED");
    aiUp.setEndTime(new Timestamp(20L));
    buffer.offer(RowChange.insert(Tables.ACTIVITY_INSTANCE, List.of(1L), ai));
    buffer.offer(RowChange.update(Tables.ACTIVITY_INSTANCE, List.of(1L), aiUp));

    final var varIn = new VariableDbModel();
    varIn.setScopeId(2L);
    varIn.setName("k");
    varIn.setValueJson("1");
    final var varUp = new VariableDbModel();
    varUp.setScopeId(2L);
    varUp.setName("k");
    varUp.setValueJson("2");
    buffer.offer(RowChange.insert(Tables.VARIABLE, List.of(2L, "k"), varIn));
    buffer.offer(RowChange.update(Tables.VARIABLE, List.of(2L, "k"), varUp));

    final var jobIn = new JobDbModel();
    jobIn.setJobId(3L);
    jobIn.setStartTime(new Timestamp(30L));
    final var jobUp = new JobDbModel();
    jobUp.setJobId(3L);
    jobUp.setState("COMPLETED");
    buffer.offer(RowChange.insert(Tables.JOB, List.of(3L), jobIn));
    buffer.offer(RowChange.update(Tables.JOB, List.of(3L), jobUp));

    final var incIn = new IncidentDbModel();
    incIn.setIncidentId(4L);
    incIn.setCreatedTime(new Timestamp(40L));
    final var incUp = new IncidentDbModel();
    incUp.setIncidentId(4L);
    incUp.setState("RESOLVED");
    incUp.setResolvedTime(new Timestamp(50L));
    buffer.offer(RowChange.insert(Tables.INCIDENT, List.of(4L), incIn));
    buffer.offer(RowChange.update(Tables.INCIDENT, List.of(4L), incUp));

    final var timerIn = new TimerDbModel();
    timerIn.setTimerId(5L);
    timerIn.setState("CREATED");
    final var timerUp = new TimerDbModel();
    timerUp.setTimerId(5L);
    timerUp.setState("TRIGGERED");
    buffer.offer(RowChange.insert(Tables.TIMER, List.of(5L), timerIn));
    buffer.offer(RowChange.update(Tables.TIMER, List.of(5L), timerUp));

    final var msgIn = new MessageSubscriptionDbModel();
    msgIn.setMessageSubscriptionId(6L);
    msgIn.setState("CREATED");
    final var msgUp = new MessageSubscriptionDbModel();
    msgUp.setMessageSubscriptionId(6L);
    msgUp.setState("CORRELATED");
    buffer.offer(RowChange.insert(Tables.MESSAGE_SUBSCRIPTION, List.of(6L), msgIn));
    buffer.offer(RowChange.update(Tables.MESSAGE_SUBSCRIPTION, List.of(6L), msgUp));

    final var sigIn = new SignalSubscriptionDbModel();
    sigIn.setSignalSubscriptionId(7L);
    sigIn.setState("CREATED");
    final var sigUp = new SignalSubscriptionDbModel();
    sigUp.setSignalSubscriptionId(7L);
    sigUp.setState("CANCELED");
    buffer.offer(RowChange.insert(Tables.SIGNAL_SUBSCRIPTION, List.of(7L), sigIn));
    buffer.offer(RowChange.update(Tables.SIGNAL_SUBSCRIPTION, List.of(7L), sigUp));

    assertThat(buffer.size()).isEqualTo(7);
    assertThat(buffer.view()).allMatch(c -> c.kind() == RowChange.Kind.INSERT);
    assertThat(ai.getStartTime()).isEqualTo(new Timestamp(10L));
    assertThat(ai.getState()).isEqualTo("COMPLETED");
    assertThat(varIn.getValueJson()).isEqualTo("2");
    assertThat(jobIn.getStartTime()).isEqualTo(new Timestamp(30L));
    assertThat(jobIn.getState()).isEqualTo("COMPLETED");
    assertThat(incIn.getCreatedTime()).isEqualTo(new Timestamp(40L));
    assertThat(incIn.getResolvedTime()).isEqualTo(new Timestamp(50L));
    assertThat(timerIn.getState()).isEqualTo("TRIGGERED");
    assertThat(msgIn.getState()).isEqualTo("CORRELATED");
    assertThat(sigIn.getState()).isEqualTo("CANCELED");
  }

  @Test
  void shouldKeepDeletesWithDifferentFilterColumnsSeparate() {
    final var buffer = new ChangeBuffer();
    buffer.offer(RowChange.deleteByColumn(Tables.USER_TASK_CANDIDATE, "task_id", 42L));
    buffer.offer(RowChange.deleteByColumn(Tables.USER_TASK_CANDIDATE, "process_instance_id", 42L));

    assertThat(buffer.size()).isEqualTo(2);
  }

  @Test
  void shouldTrackDeletesIndependentlyFromWrites() {
    final var buffer = new ChangeBuffer();
    final var variable = new VariableDbModel();
    variable.setScopeId(7L);
    variable.setName("amount");
    buffer.offer(RowChange.insert(Tables.VARIABLE, List.of(7L, "amount"), variable));
    buffer.offer(RowChange.deleteByColumn(Tables.VARIABLE, "process_instance_id", 42L));

    assertThat(buffer.size()).isEqualTo(2);
  }

  @Test
  void shouldKeepViewUntilCleared() {
    final var buffer = new ChangeBuffer();
    buffer.offer(RowChange.insert(Tables.TIMER, List.of(5L), task(5L, null)));
    buffer.advancePosition(99L);

    final var view = List.copyOf(buffer.view());
    buffer.clear();

    assertThat(buffer.isEmpty()).isTrue();
    assertThat(view).hasSize(1);
    assertThat(buffer.lastPosition()).isEqualTo(99L);
  }

  private static UserTaskDbModel task(final long id, final String assignee) {
    final var model = new UserTaskDbModel();
    model.setTaskId(id);
    model.setAssignee(assignee);
    return model;
  }
}
