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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionDefinitionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.RdbmsSinkSettings;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionDefinitionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionEvaluationRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionRequirementDefinitionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.HistoryCleanupRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Database;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.UUID;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Test;

/** DMN 三张 sink-rdbms 表（DRD、Decision、DecisionEvaluation）H2 DDL/Mapper/Handler/历史清理集成测试。 */
class DmnSinkIntegrationTest {

  @Test
  void syncsDmnDefinitionsEvaluationsAndCleansHistoryByProcessInstance() throws Exception {
    final RdbmsSinkSettings settings = new RdbmsSinkSettings();
    settings.setUrl(
        "jdbc:h2:mem:dmn_sink_"
            + UUID.randomUUID().toString().replace("-", "")
            + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
    settings.setUserName("sa");
    settings.setPassword("");
    settings.setTablePrefix("kp_");
    settings.setTableNameCase("LOWER");

    final var drdHandler = new DecisionRequirementDefinitionRecordHandler();
    final var ddHandler = new DecisionDefinitionRecordHandler();
    final var evalHandler = new DecisionEvaluationRecordHandler();
    final var cleanupHandler = new HistoryCleanupRecordHandler();
    final var flusher = new BatchFlusher();

    assertEquals(ValueType.DECISION_REQUIREMENTS, drdHandler.valueType());
    assertTrue(drdHandler.accepts(DecisionRequirementDefinitionLifeCycle.CREATED));
    assertTrue(drdHandler.accepts(DecisionRequirementDefinitionLifeCycle.DELETED));
    assertFalse(drdHandler.accepts(DecisionRequirementDefinitionLifeCycle.CREATED_DISTRIBUTE));

    assertEquals(ValueType.DECISION_DEFINITION, ddHandler.valueType());
    assertTrue(ddHandler.accepts(DecisionDefinitionLifeCycle.CREATED));
    assertTrue(ddHandler.accepts(DecisionDefinitionLifeCycle.DELETED));

    assertEquals(ValueType.DECISION_EVALUATION, evalHandler.valueType());
    assertTrue(evalHandler.accepts(DecisionEvaluationLifeCycle.EVALUATED));
    assertTrue(evalHandler.accepts(DecisionEvaluationLifeCycle.FAILED));

    try (final Database database = Database.open(settings)) {
      database.migrate(settings);

      // 1. 写入 DRD、Decision 及两条 Evaluation（一条关联流程实例，一条独立调用）
      final ChangeBuffer buf = new ChangeBuffer();
      final var drdVal = mock(DecisionRequirementDefinitionRecordValue.class);
      when(drdVal.getDecisionRequirementDefinitionId()).thenReturn(1001L);
      when(drdVal.getDecisionRequirementDefinitionKey()).thenReturn("drd_discount");
      when(drdVal.getDecisionRequirementDefinitionName()).thenReturn("Discount DRD");
      when(drdVal.getDecisionRequirementsVersion()).thenReturn(1);
      when(drdVal.getDeploymentId()).thenReturn(10L);
      when(drdVal.getResourceDefinitionId()).thenReturn(50L);
      when(drdVal.getResourceDefinitionName()).thenReturn("discount.dmn");
      when(drdVal.getResource()).thenReturn("<definitions/>".getBytes(StandardCharsets.UTF_8));
      when(drdVal.getTenantId()).thenReturn("t1");
      drdHandler.transition(
          event(drdVal, DecisionRequirementDefinitionLifeCycle.CREATED, 1), buf);

      final var ddVal = mock(DecisionDefinitionRecordValue.class);
      when(ddVal.getDecisionDefinitionId()).thenReturn(2001L);
      when(ddVal.getDecisionDefinitionKey()).thenReturn("d_discount");
      when(ddVal.getDecisionDefinitionName()).thenReturn("Discount");
      when(ddVal.getDecisionDefinitionVersion()).thenReturn(1);
      when(ddVal.getVersionTag()).thenReturn("v1.0");
      when(ddVal.getHistoryTimeToLive()).thenReturn(30);
      when(ddVal.getDecisionRequirementDefinitionId()).thenReturn(1001L);
      when(ddVal.getDecisionRequirementDefinitionKey()).thenReturn("drd_discount");
      when(ddVal.getDeploymentId()).thenReturn(10L);
      when(ddVal.getResourceDefinitionId()).thenReturn(50L);
      when(ddVal.getResourceDefinitionName()).thenReturn("discount.dmn");
      when(ddVal.getResource()).thenReturn("<definitions/>".getBytes(StandardCharsets.UTF_8));
      when(ddVal.getTenantId()).thenReturn("t1");
      ddHandler.transition(event(ddVal, DecisionDefinitionLifeCycle.CREATED, 1), buf);

      final var piEval = mockEval(3001L, 2001L, "d_discount", 1001L, "drd_discount", "EVALUATED", "\"GOLD\"", "[{\"decisionKey\":\"d_discount\"}]", false, null, null, 7777L, 8888L, "t1");
      evalHandler.transition(event(piEval, DecisionEvaluationLifeCycle.EVALUATED, 2), buf);

      final var apiEval = mockEval(3002L, 2001L, "d_discount", 1001L, "drd_discount", "FAILED", null, "[]", true, "d_discount", "inputValues violated", 0L, 0L, "t1");
      evalHandler.transition(event(apiEval, DecisionEvaluationLifeCycle.FAILED, 1), buf);

      try (final SqlSession session = database.openSession()) {
        flusher.enqueue(session, buf.view());
        session.commit();
      }

      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement()) {
        try (final ResultSet rs =
            st.executeQuery(
                "SELECT state, version_tag FROM kp_decision_definition WHERE decision_definition_id = 2001")) {
          assertTrue(rs.next());
          assertEquals("ACTIVE", rs.getString("state"));
          assertEquals("v1.0", rs.getString("version_tag"));
        }
        try (final ResultSet rs =
            st.executeQuery("SELECT COUNT(*) FROM kp_decision_evaluation")) {
          assertTrue(rs.next());
          assertEquals(2, rs.getInt(1));
        }
      }

      // 2. DELETED 事件标记定义状态为 DELETED（不破坏历史评估关联）
      final ChangeBuffer deleteBuf = new ChangeBuffer();
      ddHandler.transition(event(ddVal, DecisionDefinitionLifeCycle.DELETED, 1), deleteBuf);
      drdHandler.transition(
          event(drdVal, DecisionRequirementDefinitionLifeCycle.DELETED, 1), deleteBuf);
      try (final SqlSession session = database.openSession()) {
        flusher.enqueue(session, deleteBuf.view());
        session.commit();
      }

      // 3. 历史清理仅删除关联流程实例 7777 的评估行，保留独立 API 评估行 3002
      final ChangeBuffer cleanupBuf = new ChangeBuffer();
      final var cleanupVal = mock(HistoryCleanupRecordValue.class);
      when(cleanupVal.getProcessInstanceId()).thenReturn(7777L);
      cleanupHandler.transition(event(cleanupVal, HistoryCleanupLifeCycle.TRIGGERED, 2), cleanupBuf);
      assertTrue(
          cleanupBuf.view().stream()
              .anyMatch(c -> c.table() == Tables.DECISION_EVALUATION));
      try (final SqlSession session = database.openSession()) {
        flusher.enqueue(session, cleanupBuf.view());
        session.commit();
      }

      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement()) {
        try (final ResultSet rs =
            st.executeQuery(
                "SELECT state FROM kp_decision_definition WHERE decision_definition_id = 2001")) {
          assertTrue(rs.next());
          assertEquals("DELETED", rs.getString("state"));
        }
        try (final ResultSet rs =
            st.executeQuery(
                "SELECT state FROM kp_decision_requirement_definition WHERE decision_requirement_definition_id = 1001")) {
          assertTrue(rs.next());
          assertEquals("DELETED", rs.getString("state"));
        }
        try (final ResultSet rs =
            st.executeQuery(
                "SELECT decision_evaluation_id, state, trace_truncated, failed_decision_key"
                    + " FROM kp_decision_evaluation")) {
          assertTrue(rs.next());
          assertEquals(3002L, rs.getLong("decision_evaluation_id"));
          assertEquals("FAILED", rs.getString("state"));
          assertTrue(rs.getBoolean("trace_truncated"));
          assertEquals("d_discount", rs.getString("failed_decision_key"));
          assertFalse(rs.next());
        }
      }
    }
  }

  private static DecisionEvaluationRecordValue mockEval(
      final long evalId,
      final long defId,
      final String defKey,
      final long drdId,
      final String drdKey,
      final String state,
      final String outputJson,
      final String traceJson,
      final boolean truncated,
      final String failedKey,
      final String failureMsg,
      final long piId,
      final long aiId,
      final String tenantId) {
    final var val = mock(DecisionEvaluationRecordValue.class);
    when(val.getDecisionEvaluationId()).thenReturn(evalId);
    when(val.getDecisionDefinitionId()).thenReturn(defId);
    when(val.getDecisionDefinitionKey()).thenReturn(defKey);
    when(val.getDecisionDefinitionName()).thenReturn("Name " + defKey);
    when(val.getDecisionDefinitionVersion()).thenReturn(1);
    when(val.getDecisionRequirementDefinitionId()).thenReturn(drdId);
    when(val.getDecisionRequirementDefinitionKey()).thenReturn(drdKey);
    when(val.getDecisionOutputJson()).thenReturn(outputJson);
    when(val.getEvaluatedDecisionsJson()).thenReturn(traceJson);
    when(val.isTraceTruncated()).thenReturn(truncated);
    when(val.getState()).thenReturn(state);
    when(val.getFailedDecisionKey()).thenReturn(failedKey);
    when(val.getEvaluationFailureMessage()).thenReturn(failureMsg);
    when(val.getProcessInstanceId()).thenReturn(piId);
    when(val.getActivityInstanceId()).thenReturn(aiId);
    when(val.getProcessDefinitionId()).thenReturn(piId > 0 ? 500L : 0L);
    when(val.getProcessDefinitionKey()).thenReturn(piId > 0 ? "proc_a" : "");
    when(val.getActivityDefinitionKey()).thenReturn(piId > 0 ? "brt_1" : "");
    when(val.getEvaluationTime()).thenReturn(1_700_000_000_000L);
    when(val.getTenantId()).thenReturn(tenantId);
    return val;
  }

  @SuppressWarnings("unchecked")
  private static <T extends com.anyilanxin.orcheng.protocol.common.RecordValue>
      BusinessEventRecord<T> event(
          final T val,
          final com.anyilanxin.orcheng.protocol.business.ValueLifeCycle lc,
          final int shardId) {
    final BusinessEventRecord<T> rec = mock(BusinessEventRecord.class);
    when(rec.getValue()).thenReturn(val);
    when(rec.getValueState()).thenReturn(lc);
    when(rec.getShardId()).thenReturn(shardId);
    return rec;
  }
}
