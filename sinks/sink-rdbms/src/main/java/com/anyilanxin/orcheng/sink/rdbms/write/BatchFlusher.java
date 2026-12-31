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

import com.anyilanxin.orcheng.sink.rdbms.mapper.Dialect;
import com.anyilanxin.orcheng.sink.rdbms.mapper.SinkMappers;
import com.anyilanxin.orcheng.sink.rdbms.mapper.TableSpec;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import com.anyilanxin.orcheng.sink.rdbms.model.ActivityInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.CompensationSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ConditionalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.DecisionDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.DecisionEvaluationDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.DecisionRequirementDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.IncidentDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.JobDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.MessageSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.SignalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.TemplateDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.TimerDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskCandidateDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.VariableDbModel;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.ibatis.session.SqlSession;

/**
 * 把待写变更路由到对应实体的映射器：save 走 {@code insert}，update 走 {@code update}， 按列删除走 {@code cleanupHistory}。
 *
 * <p>会话使用批处理执行器，{@link #enqueue} 的每次调用只是入队；真正的一次性批量发送发生在 {@link SqlSession#commit()}。整个 flush
 * 在同一事务里提交，失败整体回滚——各表均使用方言原生幂等 UPSERT，配合引擎重投递保证最终一致。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BatchFlusher {

  /** PostgreSQL 多行 UPDATE ... FROM (VALUES ...) 分片上限：兼顾单次往返吞吐与 65535 绑定参数上限（最宽表 20 列 × 200 = 4000 参数）。 */
  private static final int PG_UPDATE_BATCH_CHUNK = 200;

  /** 单个行实体的目标映射器入口。 */
  @FunctionalInterface
  private interface ModelSink {

    void accept(SinkMappers mappers, Object model);
  }

  /** 多行批量更新的目标映射器入口（PostgreSQL FROM VALUES 批更新用）。 */
  @FunctionalInterface
  private interface BatchModelSink {

    void accept(SinkMappers mappers, List<?> models);
  }

  /** 按流程实例删除历史数据的映射器入口。 */
  @FunctionalInterface
  private interface HistorySink {

    void accept(SinkMappers mappers, long processInstanceId);
  }

  private final Map<TableSpec, ModelSink> inserts = new LinkedHashMap<>();
  private final Map<TableSpec, ModelSink> updates = new LinkedHashMap<>();
  private final Map<TableSpec, BatchModelSink> pgBatchUpdates = new LinkedHashMap<>();
  private final Map<TableSpec, HistorySink> historyDeletes = new LinkedHashMap<>();

  /** 按任务等值删除的路由（候选链接整任务刷新用，filterColumn=task_id）。 */
  private final Map<TableSpec, HistorySink> taskDeletes = new LinkedHashMap<>();

  public BatchFlusher() {
    inserts.put(
        Tables.PROCESS_DEFINITION,
        (m, v) -> m.processDefinition().insert((ProcessDefinitionDbModel) v));
    inserts.put(
        Tables.PROCESS_INSTANCE, (m, v) -> m.processInstance().insert((ProcessInstanceDbModel) v));
    inserts.put(
        Tables.ACTIVITY_INSTANCE,
        (m, v) -> m.activityInstance().insert((ActivityInstanceDbModel) v));
    inserts.put(Tables.VARIABLE, (m, v) -> m.variable().insert((VariableDbModel) v));
    inserts.put(Tables.USER_TASK, (m, v) -> m.userTask().insert((UserTaskDbModel) v));
    inserts.put(
        Tables.USER_TASK_CANDIDATE,
        (m, v) -> m.userTaskCandidate().insert((UserTaskCandidateDbModel) v));
    inserts.put(Tables.JOB, (m, v) -> m.job().insert((JobDbModel) v));
    inserts.put(Tables.INCIDENT, (m, v) -> m.incident().insert((IncidentDbModel) v));
    inserts.put(Tables.TIMER, (m, v) -> m.timer().insert((TimerDbModel) v));
    inserts.put(
        Tables.MESSAGE_SUBSCRIPTION,
        (m, v) -> m.messageSubscription().insert((MessageSubscriptionDbModel) v));
    inserts.put(
        Tables.SIGNAL_SUBSCRIPTION,
        (m, v) -> m.signalSubscription().insert((SignalSubscriptionDbModel) v));
    inserts.put(
        Tables.CONDITIONAL_SUBSCRIPTION,
        (m, v) -> m.conditionalSubscription().insert((ConditionalSubscriptionDbModel) v));
    inserts.put(
        Tables.COMPENSATION_SUBSCRIPTION,
        (m, v) -> m.compensationSubscription().insert((CompensationSubscriptionDbModel) v));
    inserts.put(Tables.TEMPLATE, (m, v) -> m.template().insert((TemplateDbModel) v));
    inserts.put(
        Tables.DECISION_REQUIREMENT_DEFINITION,
        (m, v) ->
            m.decisionRequirementDefinition().insert((DecisionRequirementDefinitionDbModel) v));
    inserts.put(
        Tables.DECISION_DEFINITION,
        (m, v) -> m.decisionDefinition().insert((DecisionDefinitionDbModel) v));
    inserts.put(
        Tables.DECISION_EVALUATION,
        (m, v) -> m.decisionEvaluation().insert((DecisionEvaluationDbModel) v));

    updates.put(
        Tables.PROCESS_DEFINITION,
        (m, v) -> m.processDefinition().update((ProcessDefinitionDbModel) v));
    updates.put(
        Tables.PROCESS_INSTANCE, (m, v) -> m.processInstance().update((ProcessInstanceDbModel) v));
    updates.put(
        Tables.ACTIVITY_INSTANCE,
        (m, v) -> m.activityInstance().update((ActivityInstanceDbModel) v));
    updates.put(Tables.VARIABLE, (m, v) -> m.variable().update((VariableDbModel) v));
    updates.put(Tables.USER_TASK, (m, v) -> m.userTask().update((UserTaskDbModel) v));
    updates.put(
        Tables.JOB,
        (m, v) -> {
          final var model = (JobDbModel) v;
          if (model.isActivationOnly()) {
            m.job().updateActivation(model);
          } else {
            m.job().update(model);
          }
        });
    updates.put(Tables.INCIDENT, (m, v) -> m.incident().update((IncidentDbModel) v));
    updates.put(Tables.TIMER, (m, v) -> m.timer().update((TimerDbModel) v));
    updates.put(
        Tables.MESSAGE_SUBSCRIPTION,
        (m, v) -> m.messageSubscription().update((MessageSubscriptionDbModel) v));
    updates.put(
        Tables.SIGNAL_SUBSCRIPTION,
        (m, v) -> m.signalSubscription().update((SignalSubscriptionDbModel) v));
    updates.put(
        Tables.CONDITIONAL_SUBSCRIPTION,
        (m, v) -> m.conditionalSubscription().update((ConditionalSubscriptionDbModel) v));
    updates.put(
        Tables.COMPENSATION_SUBSCRIPTION,
        (m, v) -> m.compensationSubscription().update((CompensationSubscriptionDbModel) v));
    updates.put(
        Tables.DECISION_REQUIREMENT_DEFINITION,
        (m, v) ->
            m.decisionRequirementDefinition().update((DecisionRequirementDefinitionDbModel) v));
    updates.put(
        Tables.DECISION_DEFINITION,
        (m, v) -> m.decisionDefinition().update((DecisionDefinitionDbModel) v));

    pgBatchUpdates.put(
        Tables.PROCESS_INSTANCE,
        (m, list) -> m.processInstance().updateBatch(castList(list)));
    pgBatchUpdates.put(
        Tables.ACTIVITY_INSTANCE,
        (m, list) -> m.activityInstance().updateBatch(castList(list)));
    pgBatchUpdates.put(
        Tables.USER_TASK, (m, list) -> m.userTask().updateBatch(castList(list)));
    pgBatchUpdates.put(Tables.TIMER, (m, list) -> m.timer().updateBatch(castList(list)));
    pgBatchUpdates.put(Tables.VARIABLE, (m, list) -> m.variable().updateBatch(castList(list)));

    historyDeletes.put(Tables.PROCESS_INSTANCE, (m, id) -> m.processInstance().cleanupHistory(id));
    historyDeletes.put(
        Tables.ACTIVITY_INSTANCE, (m, id) -> m.activityInstance().cleanupHistory(id));
    historyDeletes.put(Tables.VARIABLE, (m, id) -> m.variable().cleanupHistory(id));
    historyDeletes.put(Tables.USER_TASK, (m, id) -> m.userTask().cleanupHistory(id));
    historyDeletes.put(
        Tables.USER_TASK_CANDIDATE, (m, id) -> m.userTaskCandidate().cleanupHistory(id));
    historyDeletes.put(Tables.JOB, (m, id) -> m.job().cleanupHistory(id));
    historyDeletes.put(Tables.INCIDENT, (m, id) -> m.incident().cleanupHistory(id));
    historyDeletes.put(Tables.TIMER, (m, id) -> m.timer().cleanupHistory(id));
    historyDeletes.put(
        Tables.MESSAGE_SUBSCRIPTION, (m, id) -> m.messageSubscription().cleanupHistory(id));
    historyDeletes.put(
        Tables.SIGNAL_SUBSCRIPTION, (m, id) -> m.signalSubscription().cleanupHistory(id));
    historyDeletes.put(
        Tables.CONDITIONAL_SUBSCRIPTION, (m, id) -> m.conditionalSubscription().cleanupHistory(id));
    historyDeletes.put(
        Tables.COMPENSATION_SUBSCRIPTION,
        (m, id) -> m.compensationSubscription().cleanupHistory(id));
    historyDeletes.put(
        Tables.DECISION_EVALUATION, (m, id) -> m.decisionEvaluation().cleanupHistory(id));

    taskDeletes.put(Tables.USER_TASK_CANDIDATE, (m, id) -> m.userTaskCandidate().cleanupByTask(id));
  }

  /**
   * 在给定会话上按「阶段 → 表」归组入队全部变更（调用方负责一次提交或回滚）：
   *
   * <ol>
   *   <li>任务候选刷新删（{@code DELETE ... WHERE task_id = ?}）
   *   <li>全部 {@code INSERT}（同表连续入队）
   *   <li>全部 {@code UPDATE}（同表连续入队）
   *   <li>历史清理删（{@code DELETE ... WHERE process_instance_id = ?}，同表连续入队）
   * </ol>
   *
   * <p>MyBatis {@code BatchExecutor} 仅在相邻语句为同一 {@code MappedStatement} 时合批；归组后整窗变更收敛为极少数连续批次， 完整激活
   * JDBC {@code rewriteBatchedStatements=true} 多值批写。库表无外键约束，阶段顺序保持同主键 {@code
   * DELETE→INSERT→UPDATE→DELETE} 语义不变。
   *
   * @return 入队的语句数
   */
  public int enqueue(final SqlSession session, final Iterable<RowChange> changes) {
    return enqueue(session, changes, null);
  }

  public int enqueue(
      final SqlSession session, final Iterable<RowChange> changes, final Dialect dialect) {
    final Map<TableSpec, List<RowChange>> taskDeleteGroups = new LinkedHashMap<>();
    final Map<TableSpec, List<RowChange>> insertGroups = new LinkedHashMap<>();
    final Map<TableSpec, List<RowChange>> updateGroups = new LinkedHashMap<>();
    final Map<TableSpec, List<RowChange>> historyDeleteGroups = new LinkedHashMap<>();

    for (final var change : changes) {
      final var target =
          switch (change.kind()) {
            case INSERT -> insertGroups;
            case UPDATE -> updateGroups;
            case DELETE ->
                "task_id".equals(change.filterColumn()) ? taskDeleteGroups : historyDeleteGroups;
          };
      target.computeIfAbsent(change.table(), ignored -> new ArrayList<>()).add(change);
    }

    final var mappers = SinkMappers.from(session);
    var count = 0;
    count += enqueueGroups(taskDeleteGroups, mappers);
    count += enqueueGroups(insertGroups, mappers);
    count += enqueueUpdateGroups(updateGroups, mappers, dialect);
    count += enqueueGroups(historyDeleteGroups, mappers);
    return count;
  }

  private int enqueueUpdateGroups(
      final Map<TableSpec, List<RowChange>> groups,
      final SinkMappers mappers,
      final Dialect dialect) {
    var count = 0;
    for (final var entry : groups.entrySet()) {
      final TableSpec table = entry.getKey();
      final List<RowChange> group = entry.getValue();
      final BatchModelSink pgBatch =
          dialect == Dialect.POSTGRESQL ? pgBatchUpdates.get(table) : null;
      if (pgBatch != null && group.size() > 1) {
        final List<Object> models = new ArrayList<>(group.size());
        for (final var change : group) {
          models.add(change.model());
        }
        for (int from = 0; from < models.size(); from += PG_UPDATE_BATCH_CHUNK) {
          final int to = Math.min(from + PG_UPDATE_BATCH_CHUNK, models.size());
          pgBatch.accept(mappers, models.subList(from, to));
        }
        count += group.size();
        continue;
      }
      for (final var change : group) {
        route(change, mappers);
        count++;
      }
    }
    return count;
  }

  @SuppressWarnings("unchecked")
  private static <T> List<T> castList(final List<?> list) {
    return (List<T>) list;
  }

  private int enqueueGroups(
      final Map<TableSpec, List<RowChange>> groups, final SinkMappers mappers) {
    var count = 0;
    for (final var group : groups.values()) {
      for (final var change : group) {
        route(change, mappers);
        count++;
      }
    }
    return count;
  }

  private void route(final RowChange change, final SinkMappers mappers) {
    switch (change.kind()) {
      case INSERT -> dispatch(inserts, change, mappers);
      case UPDATE -> dispatch(updates, change, mappers);
      case DELETE -> {
        // 候选链接整任务刷新（filterColumn=task_id）走任务删除路由；其余按流程实例删历史
        final var delete =
            "task_id".equals(change.filterColumn())
                ? taskDeletes.get(change.table())
                : historyDeletes.get(change.table());
        if (delete == null) {
          throw new IllegalStateException("No delete route for " + change.table().name());
        }
        delete.accept(mappers, ((Number) change.keyValues().get(0)).longValue());
      }
    }
  }

  private static void dispatch(
      final Map<TableSpec, ModelSink> routes, final RowChange change, final SinkMappers mappers) {
    final var sink = routes.get(change.table());
    if (sink == null) {
      throw new IllegalStateException(
          "No route for " + change.kind() + " on " + change.table().name());
    }
    sink.accept(mappers, change.model());
  }
}
