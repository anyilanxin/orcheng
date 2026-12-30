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
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.RdbmsSinkSettings;
import com.anyilanxin.orcheng.sink.rdbms.handler.CompensationSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Database;
import com.anyilanxin.orcheng.sink.rdbms.mapper.SinkMappers;
import com.anyilanxin.orcheng.sink.rdbms.model.CompensationSubscriptionDbModel;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Test;

/** 补偿订阅 sink-rdbms 处理器、同窗口折叠与 H2 DDL/Mapper 全生命周期测试。 */
class CompensationSubscriptionHandlerTest {

  @Test
  void handlerCoversAllLifecyclesAndFoldsInsertPlusUpdatesInWindow() {
    final CompensationSubscriptionRecordHandler handler =
        new CompensationSubscriptionRecordHandler();
    assertTrue(handler.accepts(CompensationSubscriptionLifeCycle.CREATED));
    assertTrue(handler.accepts(CompensationSubscriptionLifeCycle.TRIGGERED));
    assertTrue(handler.accepts(CompensationSubscriptionLifeCycle.COMPLETED));
    assertTrue(handler.accepts(CompensationSubscriptionLifeCycle.CANCELED));

    final CompensationSubscriptionRecordValue val = mock(CompensationSubscriptionRecordValue.class);
    when(val.getCompensationSubscriptionId()).thenReturn(77L);
    when(val.getProcessInstanceId()).thenReturn(200L);
    when(val.getProcessDefinitionId()).thenReturn(10L);
    when(val.getProcessDefinitionKey()).thenReturn("comp-proc");
    when(val.getScopeActivityInstanceId()).thenReturn(200L);
    when(val.getCompensableActivityInstanceId()).thenReturn(301L);
    when(val.getCompensableActivityDefinitionKey()).thenReturn("bookHotel");
    when(val.getCompensationHandlerId()).thenReturn("cancelHotel");
    when(val.getHandlerType()).thenReturn(CompensationHandlerType.BOUNDARY_HANDLER);
    when(val.getCompletionSeq()).thenReturn(0L);
    when(val.isWaitForCompletion()).thenReturn(true);
    when(val.isCancelRollback()).thenReturn(false);
    when(val.getTenantId()).thenReturn("t1");

    final ChangeBuffer buf = new ChangeBuffer();
    handler.transition(event(val, CompensationSubscriptionLifeCycle.CREATED, 2), buf);

    when(val.getThrowActivityInstanceId()).thenReturn(401L);
    when(val.getCompensationActivityInstanceId()).thenReturn(501L);
    when(val.isWaitForCompletion()).thenReturn(false);
    when(val.isCancelRollback()).thenReturn(true);
    when(val.getVariables()).thenReturn(Map.of("reason", "rollback"));
    handler.transition(event(val, CompensationSubscriptionLifeCycle.TRIGGERED, 2), buf);

    // COMPLETED 不携带可变字段，合并后应保留 TRIGGERED 写入的字段
    when(val.getThrowActivityInstanceId()).thenReturn(0L);
    when(val.getCompensationActivityInstanceId()).thenReturn(0L);
    when(val.getVariables()).thenReturn(Map.of());
    handler.transition(event(val, CompensationSubscriptionLifeCycle.COMPLETED, 2), buf);

    final List<RowChange> folded = List.copyOf(buf.view());
    assertEquals(1, folded.size());
    assertEquals(RowChange.Kind.INSERT, folded.getFirst().kind());
    final CompensationSubscriptionDbModel m =
        (CompensationSubscriptionDbModel) folded.getFirst().model();
    assertEquals("COMPLETED", m.getState());
    assertEquals(401L, m.getThrowActivityInstanceId());
    assertEquals(501L, m.getCompensationActivityInstanceId());
    assertFalse(m.getWaitForCompletion());
    assertTrue(m.getCancelRollback());
    assertEquals("{\"reason\":\"rollback\"}", m.getVariablesJson());

    // 独立窗口：CANCELED 只更新 state，不清空触发期字段
    final ChangeBuffer cancelBuf = new ChangeBuffer();
    handler.transition(event(val, CompensationSubscriptionLifeCycle.CANCELED, 2), cancelBuf);
    final CompensationSubscriptionDbModel canceled =
        (CompensationSubscriptionDbModel) List.copyOf(cancelBuf.view()).getFirst().model();
    assertEquals("CANCELED", canceled.getState());
    assertNull(canceled.getThrowActivityInstanceId());
    assertNull(canceled.getVariablesJson());
  }

  @Test
  void h2DdlAndMapperExecuteFullLifecycleAndCleanup() throws Exception {
    final RdbmsSinkSettings settings = new RdbmsSinkSettings();
    settings.setUrl(
        "jdbc:h2:mem:comp_sink_"
            + UUID.randomUUID().toString().replace("-", "")
            + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
    settings.setUserName("sa");
    settings.setPassword("");
    settings.setTablePrefix("kp_");
    settings.setTableNameCase("LOWER");

    try (final Database database = Database.open(settings)) {
      database.migrate(settings);

      try (final SqlSession session = database.openSession()) {
        final SinkMappers mappers = SinkMappers.from(session);
        final CompensationSubscriptionDbModel insert = new CompensationSubscriptionDbModel();
        insert.setCompensationSubscriptionId(5001L);
        insert.setProcessInstanceId(6001L);
        insert.setProcessDefinitionId(10L);
        insert.setDefinitionKey("comp-proc");
        insert.setScopeActivityInstanceId(6001L);
        insert.setCompensableActivityInstanceId(7001L);
        insert.setCompensableActivityDefinitionKey("reserveFlight");
        insert.setCompensationHandlerId("cancelFlight");
        insert.setHandlerType("BOUNDARY_HANDLER");
        insert.setCompletionSeq(0L);
        insert.setWaitForCompletion(true);
        insert.setCancelRollback(false);
        insert.setTenantId("t1");
        insert.setState("CREATED");
        insert.setShardId(2);
        mappers.compensationSubscription().insert(insert);
        session.flushStatements();
        session.commit();

        final CompensationSubscriptionDbModel triggered = new CompensationSubscriptionDbModel();
        triggered.setCompensationSubscriptionId(5001L);
        triggered.setThrowActivityInstanceId(8001L);
        triggered.setCompensationActivityInstanceId(9001L);
        triggered.setWaitForCompletion(false);
        triggered.setCancelRollback(true);
        triggered.setVariablesJson("{\"amount\":42}");
        triggered.setState("TRIGGERED");
        mappers.compensationSubscription().update(triggered);
        session.flushStatements();
        session.commit();

        final CompensationSubscriptionDbModel completed = new CompensationSubscriptionDbModel();
        completed.setCompensationSubscriptionId(5001L);
        completed.setState("COMPLETED");
        mappers.compensationSubscription().update(completed);
        session.flushStatements();
        session.commit();
      }

      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement();
          final ResultSet rs =
              st.executeQuery(
                  "SELECT state, throw_activity_instance_id, compensation_activity_instance_id,"
                      + " wait_for_completion, cancel_rollback, variables_json, handler_type"
                      + " FROM kp_compensation_subscription WHERE compensation_subscription_id = 5001")) {
        assertTrue(rs.next());
        assertEquals("COMPLETED", rs.getString("state"));
        assertEquals(8001L, rs.getLong("throw_activity_instance_id"));
        assertEquals(9001L, rs.getLong("compensation_activity_instance_id"));
        assertFalse(rs.getBoolean("wait_for_completion"));
        assertTrue(rs.getBoolean("cancel_rollback"));
        assertEquals("{\"amount\":42}", rs.getString("variables_json"));
        assertEquals("BOUNDARY_HANDLER", rs.getString("handler_type"));
      }

      try (final SqlSession session = database.openSession()) {
        SinkMappers.from(session).compensationSubscription().cleanupHistory(6001L);
        session.flushStatements();
        session.commit();
      }
      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement();
          final ResultSet rs =
              st.executeQuery("SELECT COUNT(*) FROM kp_compensation_subscription")) {
        assertTrue(rs.next());
        assertEquals(0, rs.getInt(1));
      }

      // 验证分片删除与 clearAll
      try (final SqlSession session = database.openSession()) {
        final CompensationSubscriptionDbModel row = new CompensationSubscriptionDbModel();
        row.setCompensationSubscriptionId(5002L);
        row.setProcessInstanceId(6002L);
        row.setState("CREATED");
        row.setShardId(3);
        SinkMappers.from(session).compensationSubscription().insert(row);
        session.flushStatements();
        session.commit();

        SinkMappers.from(session).compensationSubscription().removePartition(3);
        session.flushStatements();
        session.commit();
      }
      try (final SqlSession session = database.openSession();
          final Statement st = session.getConnection().createStatement();
          final ResultSet rs =
              st.executeQuery("SELECT COUNT(*) FROM kp_compensation_subscription")) {
        assertTrue(rs.next());
        assertEquals(0, rs.getInt(1));
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static BusinessEventRecord<CompensationSubscriptionRecordValue> event(
      final CompensationSubscriptionRecordValue val,
      final CompensationSubscriptionLifeCycle lc,
      final int shardId) {
    final BusinessEventRecord<CompensationSubscriptionRecordValue> rec =
        mock(BusinessEventRecord.class);
    when(rec.getValue()).thenReturn(val);
    when(rec.getValueState()).thenReturn(lc);
    when(rec.getShardId()).thenReturn(shardId);
    return rec;
  }
}
