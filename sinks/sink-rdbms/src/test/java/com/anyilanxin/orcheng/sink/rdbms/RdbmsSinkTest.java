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
package com.anyilanxin.orcheng.sink.rdbms;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.incident.IncidentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobBatchLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.variable.VariableLifeCycle;
import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.sink.rdbms.mapper.TableName;
import java.sql.DriverManager;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ibatis.builder.xml.XMLMapperBuilder;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RdbmsSinkTest {

  private SqlSessionFactory verifyFactory;
  private RdbmsSink sink;
  private Fakes.RecordingController controller;
  private String jdbcUrl;

  @BeforeEach
  void setUp() throws Exception {
    // DB_CLOSE_DELAY=-1：重启用例里首个 sink 关闭会使连接池归零关池，内存库需跨连接存活到用例结束
    jdbcUrl =
        "jdbc:h2:mem:sinkrdbms_"
            + UUID.randomUUID().toString().replace("-", "")
            + ";DB_CLOSE_DELAY=-1";
    final var args =
        Map.<String, Object>of(
            "url", jdbcUrl,
            "userName", "sa",
            "password", "",
            "flushInterval", 0L);
    sink = new RdbmsSink();
    sink.initialize(Fakes.context(args));
    controller = new Fakes.RecordingController();
    sink.start(controller);
    verifyFactory = verificationFactory(jdbcUrl);
  }

  @AfterEach
  void tearDown() {
    sink.close();
  }

  @Test
  void shouldPersistOneRowPerEntityType() {
    var position = 0L;
    position = emit(position, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.CREATED, new Fakes.ProcessDefinitionValue());
    position = emit(position, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    final var activity = new Fakes.ActivityInstanceValue();
    activity.startActivityDefinitionKey = "start-gateway";
    activity.startActivityInstanceId = 777;
    position = emit(position, ValueType.ACTIVITY, ActivityInstanceLifeCycle.ACTIVATED, activity);
    final var variables = new Fakes.VariableValue();
    variables.variables.put("amount", 10);
    variables.variables.put("currency", "EUR");
    position = emit(position, ValueType.VARIABLE, VariableLifeCycle.CREATED, variables);
    position = emit(position, ValueType.USER_TASK, UserTaskLifeCycle.CREATED, new Fakes.UserTaskValue());
    position = emit(position, ValueType.JOB, JobLifeCycle.CREATED, new Fakes.JobValue());
    position = emit(position, ValueType.INCIDENT, IncidentLifeCycle.CREATED, new Fakes.IncidentValue());
    position = emit(position, ValueType.TIMER, TimerLifeCycle.CREATED, new Fakes.TimerValue());
    position = emit(position, ValueType.MESSAGE_SUBSCRIPTION, MessageSubscriptionLifeCycle.CREATED, new Fakes.MessageSubscriptionValue());
    position = emit(position, ValueType.SIGNAL_SUBSCRIPTION, SignalSubscriptionLifeCycle.CREATED, new Fakes.SignalSubscriptionValue());

    sink.flush();

    // 10 类实体各 1 行，变量展开 2 行
    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isEqualTo(11L);
      assertThat(mapper.instanceRow()).containsEntry("STATE", "ACTIVATED");
      assertThat(mapper.userTaskRow()).containsEntry("ASSIGNEE", "bob");
      // 活动实例起点信息（迁移/改单场景的起始来源）随创建事件落库
      assertThat(mapper.activityInstanceRow())
          .containsEntry("START_ACTIVITY_DEFINITION_KEY", "start-gateway")
          .containsEntry("START_ACTIVITY_INSTANCE_ID", 777L);
      assertThat(mapper.variableRows())
          .extracting(row -> row.get("VALUE_JSON"))
          .containsExactly("10", "\"EUR\"");
    }
    assertThat(controller.getPosition()).isEqualTo(position);
  }

  @Test
  void shouldCoalesceSameEntityWithinWindow() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    final var finished = new Fakes.ProcessInstanceValue();
    finished.state = ProcessInstanceState.COMPLETED;
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.COMPLETED, finished);

    sink.flush();

    // 同一窗口内两次事件收敛成一行，start_time 继承首事件的值
    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isEqualTo(1L);
      assertThat(mapper.instanceRow())
          .containsEntry("STATE", "COMPLETED")
          .containsKey("START_TIME");
    }
    assertThat(controller.getPosition()).isEqualTo(2L);
  }

  @Test
  void shouldApplyStateChangeAcrossWindows() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();

    final var suspended = new Fakes.ProcessInstanceValue();
    suspended.state = ProcessInstanceState.SUSPENDED;
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.SUSPENDED, suspended);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.instanceRow()).containsEntry("STATE", "SUSPENDED");
    }
  }

  @Test
  void shouldNotOverwriteCreateTimeColumnsOnUpdate() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();

    final var finished = new Fakes.ProcessInstanceValue();
    finished.state = ProcessInstanceState.COMPLETED;
    finished.startTime = 1_000L;
    finished.endTime = 1_600L;
    finished.duration = 600L;
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.COMPLETED, finished);
    sink.flush();

    // update 语句不触碰 start_time：终态更新后创建时间仍在、结束时间与耗时已写；发起人随事件取记录当前值，记录未改则行上不变（H2 下同样成立）
    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.instanceRow())
          .containsEntry("STATE", "COMPLETED")
          .containsEntry("START_USER_ID", "alice")
          .containsEntry("DURATION", 600L)
          .containsKey("START_TIME")
          .containsKey("END_TIME");
    }
  }

  @Test
  void shouldPersistZeroDurationWhenActivityAndProcessFinishInSameMillisecond() {
    final var activityStart = new Fakes.ActivityInstanceValue();
    activityStart.activityInstanceId = 5001L;
    activityStart.startTime = 2_000L;
    activityStart.endTime = -1L;
    activityStart.duration = -1L;
    emit(1L, ValueType.ACTIVITY, ActivityInstanceLifeCycle.ACTIVATED, activityStart);

    final var activityEnd = new Fakes.ActivityInstanceValue();
    activityEnd.activityInstanceId = 5001L;
    activityEnd.startTime = 2_000L;
    activityEnd.endTime = 2_000L;
    activityEnd.duration = 0L;
    emit(2L, ValueType.ACTIVITY, ActivityInstanceLifeCycle.COMPLETED, activityEnd);

    final var piStart = new Fakes.ProcessInstanceValue();
    piStart.processInstanceId = 6001L;
    emit(3L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, piStart);

    final var piEnd = new Fakes.ProcessInstanceValue();
    piEnd.processInstanceId = 6001L;
    piEnd.state = ProcessInstanceState.COMPLETED;
    piEnd.startTime = 2_000L;
    piEnd.endTime = 2_000L;
    piEnd.duration = 0L;
    emit(4L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.COMPLETED, piEnd);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.activityInstanceRow()).containsEntry("DURATION", 0L);
      assertThat(mapper.instanceRow()).containsEntry("DURATION", 0L);
    }
  }

  @Test
  void shouldRecoverFromRedeliveredCreateEvent() {
    final var value = new Fakes.ProcessInstanceValue();
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, value);
    sink.flush();

    // 模拟「已提交、未确认」后的重投递：同一创建事件原样再送（位置推进），UPSERT 直接幂等收敛无主键冲突回滚
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, value);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.instanceRow()).containsKey("START_TIME");
    }
    assertThat(controller.getPosition()).isEqualTo(2L);
  }

  @Test
  void shouldUpsertCrossWindowActivatingAndActivatedWithoutOverwritingStartTime() throws Exception {
    final var activating = new Fakes.ProcessInstanceValue();
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATING, activating);
    sink.flush();

    final Object initialStartTime;
    try (var session = verifyFactory.openSession()) {
      initialStartTime = session.getMapper(VerificationMapper.class).instanceRow().get("START_TIME");
    }

    // 跨窗口 ACTIVATED（仍走 insert）：幂等更新 state，绝不覆写 start_time
    final var activated = new Fakes.ProcessInstanceValue();
    activated.state = ProcessInstanceState.ACTIVATED;
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, activated);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.instanceRow())
          .containsEntry("STATE", "ACTIVATED")
          .containsEntry("START_TIME", initialStartTime);
    }
  }

  @Test
  void shouldFlushAsynchronouslyAtThresholdAndDrainOnClose() throws Exception {
    sink.close();
    final var args =
        Map.<String, Object>of(
            "url", jdbcUrl,
            "userName", "sa",
            "password", "",
            "flushInterval", 0L,
            "flushThreshold", 2,
            "asyncFlush", true);
    sink = new RdbmsSink();
    sink.initialize(Fakes.context(args));
    controller = new Fakes.RecordingController();
    sink.start(controller);

    final var v1 = new Fakes.ProcessInstanceValue();
    v1.processInstanceId = 101L;
    final var v2 = new Fakes.ProcessInstanceValue();
    v2.processInstanceId = 102L;
    final var v3 = new Fakes.ProcessInstanceValue();
    v3.processInstanceId = 103L;
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, v1);
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, v2);
    emit(3L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, v3);

    // close() 必须同步等待在途异步批并刷净剩余缓冲
    sink.close();

    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).totalRows()).isEqualTo(3L);
    }
    assertThat(controller.getPosition()).isEqualTo(3L);

    // 重建一个干净实例供 tearDown 关闭
    sink = new RdbmsSink();
    sink.initialize(Fakes.context(args));
    sink.start(new Fakes.RecordingController());
  }

  @Test
  void shouldSkipCandidateDeleteOnUserTaskCreatedWithoutCandidates() {
    final var buffer = new com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer();
    final var value = new Fakes.UserTaskValue();
    final var record =
        new Fakes.FakeRecord<>(
            1L, 1L, 1001L, 1, ValueType.USER_TASK, UserTaskLifeCycle.CREATED, value);

    new com.anyilanxin.orcheng.sink.rdbms.handler.UserTaskRecordHandler()
        .transition(record, buffer);

    assertThat(buffer.view())
        .noneMatch(
            c -> c.kind() == com.anyilanxin.orcheng.sink.rdbms.write.RowChange.Kind.DELETE);
  }

  @Test
  void shouldDeleteInstanceDataOnHistoryCleanup() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    emit(2L, ValueType.ACTIVITY, ActivityInstanceLifeCycle.ACTIVATED, new Fakes.ActivityInstanceValue());
    final var variables = new Fakes.VariableValue();
    variables.variables.put("amount", 10);
    emit(3L, ValueType.VARIABLE, VariableLifeCycle.CREATED, variables);
    emit(4L, ValueType.USER_TASK, UserTaskLifeCycle.CREATED, new Fakes.UserTaskValue());
    emit(5L, ValueType.JOB, JobLifeCycle.CREATED, new Fakes.JobValue());
    emit(6L, ValueType.INCIDENT, IncidentLifeCycle.CREATED, new Fakes.IncidentValue());
    emit(7L, ValueType.TIMER, TimerLifeCycle.CREATED, new Fakes.TimerValue());
    emit(8L, ValueType.MESSAGE_SUBSCRIPTION, MessageSubscriptionLifeCycle.CREATED, new Fakes.MessageSubscriptionValue());
    emit(9L, ValueType.SIGNAL_SUBSCRIPTION, SignalSubscriptionLifeCycle.CREATED, new Fakes.SignalSubscriptionValue());
    sink.flush();

    emit(10L, ValueType.HISTORY_CLEANUP, HistoryCleanupLifeCycle.TRIGGERED, new Fakes.HistoryCleanupValue());
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).totalRows()).isZero();
    }
    assertThat(controller.getPosition()).isEqualTo(10L);
  }

  @Test
  void shouldProjectJobBatchActivatedWithoutOverwritingJobMetadata() {
    // 跨窗口：先落 JOB.CREATED（PENDING），再落 JOB_BATCH.ACTIVATED，仅更新 state / lock_owner / lock_expire_time
    final var job = new Fakes.JobValue();
    job.jobId = 6101L;
    emit(1L, ValueType.JOB, JobLifeCycle.CREATED, job);
    sink.flush();

    final var batch = new Fakes.JobBatchValue();
    batch.jobKeys = List.of(6101L);
    batch.worker = "worker-pay-1";
    batch.timeout = 88_000L;
    emit(2L, ValueType.JOB_BATCH, JobBatchLifeCycle.ACTIVATED, batch);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var row = session.getMapper(VerificationMapper.class).jobRow();
      assertThat(row)
          .containsEntry("JOB_ID", 6101L)
          .containsEntry("STATE", "ACTIVE")
          .containsEntry("LOCK_OWNER", "worker-pay-1")
          .containsEntry("RETRIES", 3)
          .containsEntry("PRIORITY", 10)
          .containsEntry("JOB_TYPE", "pack-items");
      assertThat(row.get("LOCK_EXPIRE_TIME")).isNotNull();
      assertThat(row.get("START_TIME")).isNotNull();
    }
  }

  @Test
  void shouldProjectProcessDefinitionActivatedSuspendedAndDeleted() {
    // 初始挂起部署 -> CREATED(SUSPENDED) -> ACTIVATED(含 starter_events 回填) -> SUSPENDED -> DELETED
    final var created = new Fakes.ProcessDefinitionValue();
    created.suspension = true;
    emit(1L, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.CREATED, created);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).processDefinitionRow())
          .containsEntry("STATE", "SUSPENDED");
    }

    final var activated = new Fakes.ProcessDefinitionValue();
    activated.suspension = false;
    activated.starterEvents = List.of(new Fakes.StarterEventValue());
    emit(2L, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.ACTIVATED, activated);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var row = session.getMapper(VerificationMapper.class).processDefinitionRow();
      assertThat(row).containsEntry("STATE", "ACTIVE");
      assertThat(String.valueOf(row.get("STARTER_EVENTS"))).contains("order-created");
    }

    final var suspended = new Fakes.ProcessDefinitionValue();
    suspended.suspension = true;
    suspended.starterEvents = List.of(new Fakes.StarterEventValue());
    emit(3L, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.SUSPENDED, suspended);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).processDefinitionRow())
          .containsEntry("STATE", "SUSPENDED");
    }

    emit(4L, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.DELETED, new Fakes.ProcessDefinitionValue());
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var row = session.getMapper(VerificationMapper.class).processDefinitionRow();
      assertThat(row).containsEntry("STATE", "DELETED");
      assertThat(String.valueOf(row.get("STARTER_EVENTS"))).contains("order-created");
    }
  }

  @Test
  void shouldPurgeAllTables() {
    emit(1L, ValueType.PROCESS_DEFINITION, ProcessDefinitionLifeCycle.CREATED, new Fakes.ProcessDefinitionValue());
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();

    sink.purge();

    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).totalRows()).isZero();
    }
  }

  @Test
  void shouldAcknowledgeOnlyAfterFlush() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());

    // 未刷盘前不确认位置
    assertThat(controller.getPosition()).isEqualTo(-1L);

    sink.flush();
    assertThat(controller.getPosition()).isEqualTo(1L);
  }

  @Test
  void shouldApplyUserTaskUpdatingEvent() {
    // 加签登记/父计数变更走 UPDATING 事件：导出面必须接受并更新任务行，否则 sink 侧计数/名单停在创建值
    emit(1L, ValueType.USER_TASK, UserTaskLifeCycle.CREATED, new Fakes.UserTaskValue());

    final var updating = new Fakes.UserTaskValue();
    updating.addSignCount = 2;
    updating.addSignDepth = 2;
    updating.afterSignAssignees = List.of("carol", "dave");
    emit(2L, ValueType.USER_TASK, UserTaskLifeCycle.UPDATING, updating);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
    assertThat(mapper.userTaskRow()).containsEntry("ADD_SIGN_COUNT", 2);
    assertThat(mapper.userTaskRow()).containsEntry("ADD_SIGN_DEPTH", 2);
    }
    assertThat(controller.getPosition()).isEqualTo(2L);
  }

  @Test
  void shouldExportUserTaskDelegateUserId() {
    // 设置代办人命令写 DELEGATE_USER 事件；代办完成随 COMPLETING 事件带出：导出行都要同步 DELEGATE_USER_ID
    emit(1L, ValueType.USER_TASK, UserTaskLifeCycle.CREATED, new Fakes.UserTaskValue());

    final var delegated = new Fakes.UserTaskValue();
    delegated.delegateUserId = "carol";
    emit(2L, ValueType.USER_TASK, UserTaskLifeCycle.DELEGATE_USER, delegated);
    emit(3L, ValueType.USER_TASK, UserTaskLifeCycle.COMPLETING, delegated);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.userTaskRow()).containsEntry("DELEGATE_USER_ID", "carol");
    }
    assertThat(controller.getPosition()).isEqualTo(3L);
  }

  @Test
  void shouldExportProcessInstanceStartUserAndDelegateUserId() {
    // 修改发起人、设置代办人各写一条事件，代办取消随 CANCEL 事件带出：导出行同步 START_USER_ID 与 DELEGATE_USER_ID
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());

    final var handedOver = new Fakes.ProcessInstanceValue();
    handedOver.startUserId = "bob";
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.START_USER, handedOver);
    sink.flush();

    final var delegated = new Fakes.ProcessInstanceValue();
    delegated.startUserId = "bob";
    delegated.delegateUserId = "carol";
    emit(3L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.DELEGATE_USER, delegated);
    delegated.state = ProcessInstanceState.CANCEL;
    emit(4L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.CANCEL, delegated);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.instanceRow())
          .containsEntry("START_USER_ID", "bob")
          .containsEntry("DELEGATE_USER_ID", "carol")
          .containsEntry("STATE", "CANCEL");
    }
    assertThat(controller.getPosition()).isEqualTo(4L);
  }

  @Test
  void shouldSkipEngineReservedVariablesOnExport() {
    // 引擎保留前缀（MI 集合快照/加签展开载荷）是批处理窗口内的机械载荷，不落业务变量表；同记录业务变量照常导出
    final var variables = new Fakes.VariableValue();
    variables.variables.put("amount", 10);
    variables.variables.put("__orcheng_addsign_payload", List.of("carol"));
    variables.variables.put("__orcheng_mi_input_collection", List.of("a", "b"));
    emit(1L, ValueType.VARIABLE, VariableLifeCycle.CREATED, variables);
    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.variableRows())
          .extracting(row -> row.get("NAME"))
          .containsExactly("amount");
    }
    assertThat(controller.getPosition()).isEqualTo(1L);
  }

  @Test
  void shouldInsertRowForSequenceFlowTaking() {
    // 连线实例的首事件是 TAKING（非 ACTIVATING），必须建行而不是走 update 静默丢行
    final var flow = new Fakes.ActivityInstanceValue();
    flow.activityInstanceId = 3002;
    flow.activityElementType = BpmnElementType.SEQUENCE_FLOW;
    flow.startActivityInstanceId = 3001;
    emit(1L, ValueType.ACTIVITY, ActivityInstanceLifeCycle.TAKING, flow);

    sink.flush();

    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isOne();
      assertThat(mapper.activityInstanceRow())
          .containsEntry("ACTIVITY_DEFINITION_TYPE", "SEQUENCE_FLOW")
          .containsEntry("START_ACTIVITY_INSTANCE_ID", 3001L);
    }
    assertThat(controller.getPosition()).isEqualTo(1L);
  }

  @Test
  void shouldWriteOwnPositionRowOnFlush() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.COMPLETED, new Fakes.ProcessInstanceValue());

    sink.flush();

    // 位置行与数据同事务落库，行值即本窗确认点
    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).sinkPositionRow()).isEqualTo(2L);
    }
  }

  @Test
  void shouldResumeFromOwnPositionRowAfterRestart() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();

    // 重启：新实例、新引擎位置（-1）；start() 只读位置行用于跳过，不反推引擎
    // （外部库位置可能跨数据世代——重建 data/ 等——反推会把引擎投递游标推到日志之外导致启动失败）
    sink.close();
    final var args =
        Map.<String, Object>of(
            "url", jdbcUrl, "userName", "sa", "password", "", "flushInterval", 0L);
    sink = new RdbmsSink();
    sink.initialize(Fakes.context(args));
    controller = new Fakes.RecordingController();
    sink.start(controller);
    assertThat(controller.getPosition()).isEqualTo(-1L);

    // 引擎侧位置丢失后的重放：同位置记录再送一遍，低于权威位置直接跳过，不产生重复行；
    // 跳过窗口的空刷盘照常确认，引擎位置经 ack 自然追平
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();
    assertThat(controller.getPosition()).isEqualTo(1L);
    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).totalRows()).isOne();
    }

    // 权威位置之后的记录正常落库
    final var finished = new Fakes.ProcessInstanceValue();
    finished.state = ProcessInstanceState.COMPLETED;
    emit(2L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.COMPLETED, finished);
    sink.flush();
    try (var session = verifyFactory.openSession()) {
      assertThat(session.getMapper(VerificationMapper.class).instanceRow())
          .containsEntry("STATE", "COMPLETED");
      assertThat(session.getMapper(VerificationMapper.class).sinkPositionRow()).isEqualTo(2L);
    }
    assertThat(controller.getPosition()).isEqualTo(2L);
  }

  @Test
  void shouldResetOwnPositionRowOnPurge() {
    emit(1L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, new Fakes.ProcessInstanceValue());
    sink.flush();

    sink.purge();

    // 分区级清理：本分区数据与位置行一并清空并重建 -1 行
    try (var session = verifyFactory.openSession()) {
      final var mapper = session.getMapper(VerificationMapper.class);
      assertThat(mapper.totalRows()).isZero();
      assertThat(mapper.sinkPositionRow()).isEqualTo(-1L);
    }
  }

  @Test
  void shouldPurgeOnlyOwnPartitionAndPreserveOtherPartitions() throws Exception {
    final var p1 = new Fakes.ProcessInstanceValue();
    p1.processInstanceId = 1001L;
    emit(5L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, p1);
    sink.flush();

    // 同一外部库下再起一个分区 2 的 Sink，写入分区 2 的业务数据与位置行
    final var args =
        Map.<String, Object>of(
            "url", jdbcUrl, "userName", "sa", "password", "", "flushInterval", 0L);
    final var sinkP2 = new RdbmsSink();
    sinkP2.initialize(Fakes.context(args, 2));
    sinkP2.start(new Fakes.RecordingController());
    try {
      final var p2 = new Fakes.ProcessInstanceValue();
      p2.processInstanceId = 2002L;
      sinkP2.sink(
          new Fakes.FakeRecord<>(
              9L, 1L, 2002L, 2, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, p2));
      sinkP2.flush();

      // 对分区 1 执行 purge()（并验证幂等重复调用）：仅清理分区 1 数据与位点，分区 2 完好无损
      sink.purge();
      sink.purge();

      try (var session = verifyFactory.openSession()) {
        final var mapper = session.getMapper(VerificationMapper.class);
        assertThat(mapper.instanceCountForShard(1)).isZero();
        assertThat(mapper.sinkPositionRowForPartition(1)).isEqualTo(-1L);
        assertThat(mapper.instanceCountForShard(2)).isOne();
        assertThat(mapper.sinkPositionRowForPartition(2)).isEqualTo(9L);
      }
    } finally {
      sinkP2.close();
    }
  }

  @Test
  void shouldDeleteOnlyPositionRowOnRemovedAndPreserveBusinessRows() throws Exception {
    final var p1 = new Fakes.ProcessInstanceValue();
    p1.processInstanceId = 1001L;
    emit(5L, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, p1);
    sink.flush();

    final var args =
        Map.<String, Object>of(
            "url", jdbcUrl, "userName", "sa", "password", "", "flushInterval", 0L);
    final var sinkP2 = new RdbmsSink();
    sinkP2.initialize(Fakes.context(args, 2));
    sinkP2.start(new Fakes.RecordingController());
    try {
      final var p2 = new Fakes.ProcessInstanceValue();
      p2.processInstanceId = 2002L;
      sinkP2.sink(
          new Fakes.FakeRecord<>(
              9L, 1L, 2002L, 2, ValueType.PROCESS_INSTANCE, ProcessInstanceLifeCycle.ACTIVATED, p2));
      sinkP2.flush();

      // 缩容移除分区 1：removed() 仅删分区 1 的位置行，保留已合并业务行且不影响分区 2；重复调用与随后 close() 均不重建位置行
      sink.removed();
      sink.removed();
      sink.close();

      try (var session = verifyFactory.openSession()) {
        final var mapper = session.getMapper(VerificationMapper.class);
        assertThat(mapper.sinkPositionRowForPartition(1)).isNull();
        assertThat(mapper.instanceCountForShard(1)).isOne();
        assertThat(mapper.sinkPositionRowForPartition(2)).isEqualTo(9L);
        assertThat(mapper.instanceCountForShard(2)).isOne();
      }

      // 后续扩容重建分区 1（从位点 1 起步）：不会因旧位点 5 跳过新记录
      final var recreatedP1 = new RdbmsSink();
      recreatedP1.initialize(Fakes.context(args, 1));
      final var recreatedController = new Fakes.RecordingController();
      recreatedP1.start(recreatedController);
      try {
        final var p1New = new Fakes.ProcessInstanceValue();
        p1New.processInstanceId = 3003L;
        recreatedP1.sink(
            new Fakes.FakeRecord<>(
                1L,
                1L,
                3003L,
                1,
                ValueType.PROCESS_INSTANCE,
                ProcessInstanceLifeCycle.ACTIVATED,
                p1New));
        recreatedP1.flush();

        try (var session = verifyFactory.openSession()) {
          final var mapper = session.getMapper(VerificationMapper.class);
          assertThat(mapper.instanceCountForShard(1)).isEqualTo(2L);
          assertThat(mapper.sinkPositionRowForPartition(1)).isEqualTo(1L);
        }
        assertThat(recreatedController.getPosition()).isEqualTo(1L);
      } finally {
        recreatedP1.close();
      }
    } finally {
      sinkP2.close();
    }

    // 供 tearDown 安全 close
    sink = new RdbmsSink();
    sink.initialize(Fakes.context(args, 1));
    sink.start(new Fakes.RecordingController());
  }

  @Test
  void shouldCreateTablesWithRemarks() throws Exception {
    // 自动建表带表注释：setTableRemarks changeset 对全部 sink 管理表落 REMARKS（前缀与大小写策略取配置默认值）
    final var settings = new RdbmsSinkSettings();
    final var tables =
        List.of(
            TableName.PROCESS_DEFINITION,
            TableName.PROCESS_INSTANCE,
            TableName.ACTIVITY_INSTANCE,
            TableName.VARIABLE,
            TableName.USER_TASK,
            TableName.JOB,
            TableName.INCIDENT,
            TableName.TIMER,
            TableName.MESSAGE_SUBSCRIPTION,
            TableName.SIGNAL_SUBSCRIPTION,
            TableName.POSITION);
    try (final var connection = DriverManager.getConnection(jdbcUrl, "sa", "")) {
      final var metadata = connection.getMetaData();
      for (final var table : tables) {
        final var physicalName =
            table.physicalName(settings.getTablePrefix(), settings.resolvedTableNameCase());
        try (final var rows = metadata.getTables(null, null, physicalName, new String[] {"TABLE"})) {
          assertThat(rows.next()).as("table %s exists", physicalName).isTrue();
          assertThat(rows.getString("REMARKS")).as("remarks of %s", physicalName).isNotBlank();
        }
      }
    }
  }

  private long emit(
      final long position,
      final ValueType valueType,
      final ValueLifeCycle lifecycle,
      final RecordValue value) {
    final var record =
        new Fakes.FakeRecord<>(position, 1L, 1_000L + position, 1, valueType, lifecycle, value);
    sink.sink(record);
    return position;
  }

  private static SqlSessionFactory verificationFactory(final String jdbcUrl) throws Exception {
    final var configuration = new Configuration();
    final var properties = new java.util.Properties();
    properties.setProperty("user", "sa");
    properties.setProperty("password", "");
    configuration.setEnvironment(
        new Environment(
            "verify",
            new JdbcTransactionFactory(),
            new UnpooledDataSource("org.h2.Driver", jdbcUrl, properties)));
    configuration.addMapper(VerificationMapper.class);
    try (var input = Resources.getResourceAsStream("mapper/test/Verify.xml")) {
      new XMLMapperBuilder(input, configuration, "mapper/test/Verify.xml", configuration.getSqlFragments())
          .parse();
    }
    return new SqlSessionFactoryBuilder().build(configuration);
  }
}
