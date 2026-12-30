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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.sink.rdbms.RdbmsSinkSettings;
import com.anyilanxin.orcheng.sink.rdbms.handler.ConditionalSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Database;
import com.anyilanxin.orcheng.sink.rdbms.mapper.SinkMappers;
import com.anyilanxin.orcheng.sink.rdbms.model.ConditionalSubscriptionDbModel;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Test;

/** Phase 3 sink-rdbms 条件订阅处理器、同窗口折叠与 H2 DDL/Mapper 全生命周期测试。 */
class ConditionalSubscriptionHandlerTest {

  @Test
  @SuppressWarnings("unchecked")
  void handlerCoversAllLifecyclesAndFoldsInsertPlusUpdateInWindow() {
    final ConditionalSubscriptionRecordHandler handler = new ConditionalSubscriptionRecordHandler();
    assertTrue(handler.accepts(ConditionalSubscriptionLifeCycle.CREATED));
    assertFalse(handler.accepts(ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED));
    assertTrue(handler.accepts(ConditionalSubscriptionLifeCycle.UPDATED));
    assertTrue(handler.accepts(ConditionalSubscriptionLifeCycle.TRIGGERED));
    assertTrue(handler.accepts(ConditionalSubscriptionLifeCycle.CANCELED));
    assertFalse(handler.accepts(ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED));

    final ConditionalSubscriptionRecordValue val = mock(ConditionalSubscriptionRecordValue.class);
    when(val.getConditionalSubscriptionId()).thenReturn(99L);
    when(val.getSubscriptionType()).thenReturn(ConditionalSubscriptionType.BOUNDARY_EVENT);
    when(val.isInterrupting()).thenReturn(false);
    when(val.isLastEvaluated()).thenReturn(false);
    when(val.getConditionExpression()).thenReturn("=amount > 100");
    when(val.getProcessInstanceId()).thenReturn(200L);
    when(val.getActivityInstanceId()).thenReturn(300L);
    when(val.getProcessDefinitionId()).thenReturn(10L);
    when(val.getProcessDefinitionKey()).thenReturn("cond-proc");
    when(val.getActivityDefinitionKey()).thenReturn("bCond");
    when(val.getTenantId()).thenReturn("t1");

    final ChangeBuffer buf = new ChangeBuffer();
    handler.transition(event(val, ConditionalSubscriptionLifeCycle.CREATED, 2), buf);
    when(val.isLastEvaluated()).thenReturn(true);
    handler.transition(event(val, ConditionalSubscriptionLifeCycle.UPDATED, 2), buf);
    final List<RowChange> folded = List.copyOf(buf.view());
    assertEquals(1, folded.size());
    assertEquals(RowChange.Kind.INSERT, folded.getFirst().kind());
    final ConditionalSubscriptionDbModel m =
        (ConditionalSubscriptionDbModel) folded.getFirst().model();
    assertEquals("UPDATED", m.getState());
    assertTrue(m.getLastEvaluated());

    // 取消不携带 lastEvaluated，合并后仍保留原 true
    handler.transition(event(val, ConditionalSubscriptionLifeCycle.CANCELED, 2), buf);
    final ConditionalSubscriptionDbModel canceled =
        (ConditionalSubscriptionDbModel) List.copyOf(buf.view()).getFirst().model();
    assertEquals("CANCELED", canceled.getState());
    assertTrue(canceled.getLastEvaluated());

    // 独立窗口：TRIGGERED 的 UPDATE 不覆盖 lastEvaluated（保持 null 交由 SQL 保留原列值）
    final ChangeBuffer updBuf = new ChangeBuffer();
    handler.transition(event(val, ConditionalSubscriptionLifeCycle.TRIGGERED, 2), updBuf);
    final ConditionalSubscriptionDbModel trig =
        (ConditionalSubscriptionDbModel) List.copyOf(updBuf.view()).getFirst().model();
    assertEquals("TRIGGERED", trig.getState());
    assertNull(trig.getLastEvaluated());
  }

  @Test
  void h2DdlAndMapperExecuteFullLifecycleAndPreserveLastEvaluated() throws Exception {
    final RdbmsSinkSettings settings = new RdbmsSinkSettings();
    settings.setUrl(
        "jdbc:h2:mem:cond_sink_p3_"
            + UUID.randomUUID().toString().replace("-", "")
            + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
    settings.setUserName("sa");
    settings.setPassword("");
    settings.setTablePrefix("oc_");
    settings.setTableNameCase("LOWER");

    try (final Database database = Database.open(settings)) {
      database.migrate(settings);

      try (final SqlSession session = database.openSession()) {
        final SinkMappers mappers = SinkMappers.from(session);
        final ConditionalSubscriptionDbModel insert = new ConditionalSubscriptionDbModel();
        insert.setConditionalSubscriptionId(1001L);
        insert.setSubscriptionType("BOUNDARY_EVENT");
        insert.setInterrupting(false);
        insert.setLastEvaluated(false);
        insert.setConditionExpression("=flag == true");
        insert.setProcessInstanceId(2001L);
        insert.setActivityInstanceId(3001L);
        insert.setProcessDefinitionId(10L);
        insert.setDefinitionKey("cond-proc");
        insert.setActivityKey("bCond");
        insert.setTenantId("t1");
        insert.setState("CREATED");
        insert.setShardId(2);
        mappers.conditionalSubscription().insert(insert);
        session.flushStatements();
        session.commit();

        final ConditionalSubscriptionDbModel updTrue = new ConditionalSubscriptionDbModel();
        updTrue.setConditionalSubscriptionId(1001L);
        updTrue.setLastEvaluated(true);
        updTrue.setState("UPDATED");
        mappers.conditionalSubscription().update(updTrue);
        session.flushStatements();
        session.commit();

        final ConditionalSubscriptionDbModel cancel = new ConditionalSubscriptionDbModel();
        cancel.setConditionalSubscriptionId(1001L);
        cancel.setState("CANCELED");
        mappers.conditionalSubscription().update(cancel);
        session.flushStatements();
        session.commit();
      }

      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement();
          final ResultSet rs =
              st.executeQuery(
                  "SELECT state, last_evaluated, interrupting, condition_expression FROM oc_conditional_subscription WHERE conditional_subscription_id = 1001")) {
        assertTrue(rs.next());
        assertEquals("CANCELED", rs.getString("state"));
        assertTrue(rs.getBoolean("last_evaluated"));
        assertFalse(rs.getBoolean("interrupting"));
        assertEquals("=flag == true", rs.getString("condition_expression"));
      }

      // 历史清理与分片移除
      try (final SqlSession session = database.openSession()) {
        SinkMappers.from(session).conditionalSubscription().cleanupHistory(2001L);
        session.flushStatements();
        session.commit();
      }
      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement();
          final ResultSet rs =
              st.executeQuery("SELECT COUNT(*) FROM oc_conditional_subscription")) {
        assertTrue(rs.next());
        assertEquals(0, rs.getInt(1));
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static BusinessEventRecord<ConditionalSubscriptionRecordValue> event(
      final ConditionalSubscriptionRecordValue val,
      final ConditionalSubscriptionLifeCycle lc,
      final int shardId) {
    final BusinessEventRecord<ConditionalSubscriptionRecordValue> rec =
        mock(BusinessEventRecord.class);
    when(rec.getValue()).thenReturn(val);
    when(rec.getValueState()).thenReturn(lc);
    when(rec.getShardId()).thenReturn(shardId);
    return rec;
  }
}
