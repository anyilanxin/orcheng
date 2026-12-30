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
package com.anyilanxin.orcheng.engine.bpmn.command;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.BoundaryEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor.ConditionalEvaluateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor.ConditionalStartEvaluateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.processor.TimerTriggerProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalStartEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.MutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.utils.Either;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Phase 2 真实 RocksDB 测试：非并行多重开始事件（OR）与定义生命周期联动、非并行多重边界事件（中断/非中断 OR、原子失败回滚、激活期
 * Conditional 初评、双 timeCycle 独立重调度与双 Conditional 独立边沿翻转）。
 */
class MultipleEventsPhase2Test {
  private static final int LOCAL_SHARD = 2;
  private static final long REQ_ID = 700L;
  private static final long PI_ID = Protocol.encodeShardId(LOCAL_SHARD, 100L);
  private static final long AI_ID = Protocol.encodeShardId(LOCAL_SHARD, 200L);

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private BusinessRepository repoSpy;
  private MutableBpmnResourceRepository bpmnRepo;
  private LogEventWriter writer;
  private VariableBehavior varBehavior;
  private CatchEventBehavior catchBehavior;
  private ProcessDefinitionBehavior defBehavior;
  private ActivityInstanceBehavior actBehavior;
  private BatchBehavior batchBehavior;
  private IncidentBehavior incidentBehavior;
  private TimerDueDateChecker timerChecker;
  private ScriptEngine scriptEngine;
  private AtomicLong globalSeq;
  private AtomicLong shardSeq;
  private AtomicLong nowMillis;
  private Map<Long, ProcessDefinitionRecord> latestDefs;
  private Map<Long, ProcessDefinitionRuntime> runtimes;
  private Map<String, ProcessDefinitionRecord> latestByKey;
  private List<ProcessInstanceRecord> startedProcesses;
  private List<ActivityInstanceRecord> activatingActivities;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("multi-p2").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();
    repoSpy = spy(realRepo);
    bpmnRepo = mock(MutableBpmnResourceRepository.class);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    scriptEngine = ScriptEngineFactory.createScriptEngine();
    globalSeq = new AtomicLong(10L);
    shardSeq = new AtomicLong(1000L);
    nowMillis = new AtomicLong(1_000_000L);
    latestDefs = new HashMap<>();
    runtimes = new HashMap<>();
    latestByKey = new HashMap<>();
    startedProcesses = new ArrayList<>();
    activatingActivities = new ArrayList<>();

    when(bpmnRepo.getRuntime(anyLong())).thenAnswer(inv -> runtimes.get(inv.getArgument(0)));
    when(bpmnRepo.get(any(String.class), any(String.class)))
        .thenAnswer(inv -> latestByKey.get(inv.getArgument(0) + "|" + inv.getArgument(1)));

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.millis()).thenAnswer(_ -> nowMillis.get());
    when(writer.nextGlobalKey())
        .thenAnswer(
            _ -> Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, globalSeq.incrementAndGet()));
    when(writer.nextShardKey())
        .thenAnswer(_ -> Protocol.encodeShardId(LOCAL_SHARD, shardSeq.incrementAndGet()));
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(LOCAL_SHARD, shardSeq.incrementAndGet()));

    varBehavior = new VariableBehavior(writer);
    actBehavior = mock(ActivityInstanceBehavior.class);
    batchBehavior = mock(BatchBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);
    final InputOutputBehavior ioBehavior = mock(InputOutputBehavior.class);
    when(ioBehavior.createActivityInput(any(), any())).thenReturn(Either.right(true));

    when(behavior.variableBehavior()).thenReturn(varBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(actBehavior);
    when(behavior.batchBehavior()).thenReturn(batchBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(ioBehavior);
    when(behavior.sequenceFlowBehavior()).thenReturn(mock(SequenceFlowBehavior.class));
    when(behavior.distributeSerialBehavior()).thenReturn(mock(DistributeSerialBehavior.class));

    catchBehavior = new CatchEventBehavior(writer, varBehavior, timerChecker, mock(JobBehavior.class));
    defBehavior = new ProcessDefinitionBehavior(writer, catchBehavior);
    when(behavior.catchEvent()).thenReturn(catchBehavior);
    when(behavior.processDefinitionBehavior()).thenReturn(defBehavior);

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object rec = inv.getArgument(3);
              if (lc == MessageSubscriptionLifeCycle.CREATED
                  || lc == MessageSubscriptionLifeCycle.DISTRIBUTE_CREATED) {
                realRepo.messageEventRepository().save(key, (MessageSubscriptionRecord) rec);
              } else if (lc == MessageSubscriptionLifeCycle.CANCELED
                  || lc == MessageSubscriptionLifeCycle.CORRELATED
                  || lc == MessageSubscriptionLifeCycle.DISTRIBUTE_CANCELED) {
                realRepo.messageEventRepository().delete(key);
              } else if (lc == SignalSubscriptionLifeCycle.CREATED
                  || lc == SignalSubscriptionLifeCycle.DISTRIBUTE_CREATED) {
                realRepo.signalEventRepository().save(key, (SignalSubscriptionRecord) rec);
              } else if (lc == SignalSubscriptionLifeCycle.CANCELED
                  || lc == SignalSubscriptionLifeCycle.CORRELATED
                  || lc == SignalSubscriptionLifeCycle.DISTRIBUTE_CANCELED) {
                realRepo.signalEventRepository().delete(key);
              } else if (lc == ConditionalSubscriptionLifeCycle.CREATED) {
                realRepo.conditionalEventRepository().save(key, (ConditionalSubscriptionRecord) rec);
              } else if (lc == ConditionalSubscriptionLifeCycle.UPDATED) {
                realRepo.conditionalEventRepository().update(key, (ConditionalSubscriptionRecord) rec);
              } else if (lc == ConditionalSubscriptionLifeCycle.CANCELED
                  || lc == ConditionalSubscriptionLifeCycle.TRIGGERED) {
                realRepo.conditionalEventRepository().delete(key);
              } else if (lc == TimerLifeCycle.CREATED) {
                realRepo.timerEventRepository().save(key, (TimerEventRecord) rec);
              } else if (lc == TimerLifeCycle.CANCELED || lc == TimerLifeCycle.TRIGGERED) {
                realRepo.timerEventRepository().delete(key);
              } else if (lc == ProcessDefinitionLifeCycle.ACTIVATED) {
                final ProcessDefinitionRecord def = (ProcessDefinitionRecord) rec;
                latestDefs.put(def.getProcessDefinitionId(), def);
                latestByKey.put(def.getProcessDefinitionKey() + "|" + def.getTenantId(), def);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object rec = inv.getArgument(3);
              if (lc == ProcessInstanceLifeCycle.ACTIVATING
                  && rec instanceof final ProcessInstanceRecord pi) {
                startedProcesses.add(copyPi(pi));
              } else if (lc == ActivityInstanceLifeCycle.ACTIVATING
                  && rec instanceof final ActivityInstanceRecord ai) {
                activatingActivities.add(copyAi(ai));
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
    }
  }

  @Test
  void multipleStartEventOrTriggersForAllFourTypesAndDefinitionLifecycle() {
    final String xmlV1 =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="m1" name="startMsg"/>
          <bpmn:signal id="s1" name="startSig"/>
          <bpmn:process id="multiStartProc" isExecutable="true">
            <bpmn:startEvent id="stMulti">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd0" messageRef="m1"/>
              <bpmn:signalEventDefinition id="sd1" signalRef="s1"/>
              <bpmn:timerEventDefinition id="sd2">
                <bpmn:timeCycle>R3/PT10S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
              <bpmn:conditionalEventDefinition id="sd3">
                <bpmn:condition>=condA == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
              <bpmn:conditionalEventDefinition id="sd4">
                <bpmn:condition>=condB == 7</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:startEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="stMulti" targetRef="e1"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess pV1 = parse(xmlV1);
    final ProcessDefinitionRecord defV1 = registerDef(1L, "multiStartProc", 1, pV1, false);
    defBehavior.registerStartEvent(defV1, pV1.getStartEvents());
    defBehavior.registerStartTimerEvent(defV1, pV1.getStartEvents());

    assertEquals(4, defV1.starterEvents().size());
    assertEquals(0, defV1.starterEvents().get(0).getEventDefinitionIndex());
    assertEquals(1, defV1.starterEvents().get(1).getEventDefinitionIndex());
    assertEquals(3, defV1.starterEvents().get(2).getEventDefinitionIndex());
    assertEquals(4, defV1.starterEvents().get(3).getEventDefinitionIndex());

    // 1. Message sub-definition triggers
    final MessageSubscriptionCorrelateProcessor msgProc =
        new MessageSubscriptionCorrelateProcessor(writer);
    msgProc.processRecordNew(
        mockLogRecord(
            MessageDistributeCorrelateLifeCycle.CREATE,
            101L,
            new MessageDistributeCorrelateRecord()
                .setDistributeMessageSubscriptionId(101L)
                .setMessageName("startMsg")
                .setTenantId("t1")));
    assertEquals(1, startedProcesses.size());
    assertTrue(startedProcesses.getLast().getStartActivityDefinitionKeys().contains("stMulti"));

    // 2. Signal sub-definition triggers
    final SignalSubscriptionCorrelateProcessor sigProc =
        new SignalSubscriptionCorrelateProcessor(writer);
    sigProc.processRecordNew(
        mockLogRecord(
            SignalDistributeCorrelateLifeCycle.CREATE,
            102L,
            new SignalDistributeCorrelateRecord()
                .setDistributeSignalSubscriptionId(102L)
                .setSignalName("startSig")
                .setTenantId("t1")));
    assertEquals(2, startedProcesses.size());

    // 3. Timer sub-definition triggers and reschedules with eventDefinitionIndex=2
    final List<TimerEventRecord> startTimers = new ArrayList<>();
    realRepo
        .timerEventRepository()
        .forEachStartTimer(
            t -> {
              startTimers.add(t);
              return true;
            });
    assertEquals(1, startTimers.size());
    assertEquals(2, startTimers.getFirst().getEventDefinitionIndex());
    new TimerTriggerProcessor(writer)
        .processRecord(mockLogRecord(TimerLifeCycle.TRIGGER, startTimers.getFirst().getTimerId(), startTimers.getFirst()));
    assertEquals(3, startedProcesses.size());
    final List<TimerEventRecord> rescheduled = new ArrayList<>();
    realRepo
        .timerEventRepository()
        .forEachStartTimer(
            t -> {
              rescheduled.add(t);
              return true;
            });
    assertEquals(1, rescheduled.size());
    assertEquals(2, rescheduled.getFirst().getEventDefinitionIndex());

    // 4. Conditional sub-definition #4 (condB == 7) triggers independently of #3 (condA == true)
    new ConditionalStartEvaluateProcessor(writer)
        .processRecord(
            mockLogRecord(
                null,
                104L,
                new ConditionalStartEvaluateRecord()
                    .setConditionalEvaluationId(104L)
                    .setTenantId("t1")
                    .setProcessDefinitionKey("multiStartProc")
                    .setVariables(Map.of("condA", false, "condB", 7))));
    assertEquals(4, startedProcesses.size());

    // 5. Suspend v1 only cancels v1; upgrade to v2 and canceling v1 leaves v2 intact
    final ProcessDefinitionRecord defV2 = registerDef(2L, "multiStartProc", 2, pV1, false);
    defBehavior.registerStartEvent(defV2, pV1.getStartEvents());
    defBehavior.registerStartTimerEvent(defV2, pV1.getStartEvents());
    defBehavior.cancelRegisterStartEvent(false, defV1, true);

    final int[] v2Conds = {0};
    realRepo
        .conditionalEventRepository()
        .visitorStartConditionalByTenantAndProcessDefinitionKey(
            "t1",
            "multiStartProc",
            c -> {
              assertEquals(2L, c.getProcessDefinitionId());
              v2Conds[0]++;
              return true;
            });
    assertEquals(2, v2Conds[0]);

    // 6. Empty starterEvents() fallback restore from model
    final ProcessDefinitionRecord defV2Empty =
        new ProcessDefinitionRecord()
            .setProcessDefinitionId(2L)
            .setProcessDefinitionKey("multiStartProc")
            .setProcessDefinitionVersion(2)
            .setSuspension(false)
            .setTenantId("t1");
    latestDefs.put(2L, defV2Empty);
    latestByKey.put("multiStartProc|t1", defV2Empty);
    defBehavior.restoreStartEventsIfLatest(false, defV2Empty);
    assertEquals(4, defV2Empty.starterEvents().size());
  }

  @Test
  void interruptingMultipleBoundaryOrGuardsHostAndRollbackOnBadSubDefinition() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="m1" name="cancelMsg">
            <bpmn:extensionElements><orcheng:subscription correlationKey="=orderId"/></bpmn:extensionElements>
          </bpmn:message>
          <bpmn:signal id="s1" name="cancelSig"/>
          <bpmn:process id="intBndProc" isExecutable="true">
            <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
            <bpmn:userTask id="t1"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:userTask>
            <bpmn:boundaryEvent id="bInt" attachedToRef="t1" cancelActivity="true">
              <bpmn:outgoing>f3</bpmn:outgoing>
              <bpmn:messageEventDefinition id="bd0" messageRef="m1"/>
              <bpmn:signalEventDefinition id="bd1" signalRef="s1"/>
              <bpmn:conditionalEventDefinition id="bd2">
                <bpmn:condition>=abort == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="t1" targetRef="e1"/>
            <bpmn:sequenceFlow id="f3" sourceRef="bInt" targetRef="e2"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parse(xml);
    registerDef(10L, "intBndProc", 1, process, false);
    final BpmnBoundaryEvent bInt = process.getElementById("bInt", BpmnBoundaryEvent.class);

    // (a) Missing correlationKey variable -> atomic failure, zero subscriptions created
    seedHostAndVars(10L, "intBndProc", Map.of("abort", false));
    final var failed = catchBehavior.subscribeBoundaryEvent(List.of(bInt), hostContext(10L));
    assertTrue(failed.isLeft());
    assertEquals(0, countActivitySubs(AI_ID));

    // (b) Activation-time conditional=true -> triggers once and leaves ZERO subscriptions
    varBehavior.resetBatchCache();
    seedHostAndVars(10L, "intBndProc", Map.of("orderId", "O-1", "abort", true));
    final var immediate = catchBehavior.subscribeBoundaryEvent(List.of(bInt), hostContext(10L));
    assertTrue(immediate.isRight());
    assertEquals(0, countActivitySubs(AI_ID));
    assertEquals(1, activatingActivities.size());
    assertEquals("bInt", activatingActivities.getFirst().getActivityDefinitionKey());

    // (c) Normal activation -> 3 subs coexist; interrupting BoundaryEventProcessor runs batch cancel
    activatingActivities.clear();
    varBehavior.resetBatchCache();
    seedHostAndVars(10L, "intBndProc", Map.of("orderId", "O-2", "abort", false));
    assertTrue(catchBehavior.subscribeBoundaryEvent(List.of(bInt), hostContext(10L)).isRight());
    assertEquals(3, countActivitySubs(AI_ID));

    // Conditional re-eval matches -> triggers boundary once
    varBehavior.resetBatchCache();
    seedHostAndVars(10L, "intBndProc", Map.of("orderId", "O-2", "abort", true));
    new ConditionalEvaluateProcessor(writer)
        .processRecord(
            mockLogRecord(
                null,
                201L,
                new ConditionalEvaluateRecord()
                    .setProcessInstanceId(PI_ID)
                    .setChangedScopeId(PI_ID)
                    .setChangedVarKeys(List.of("abort"))));
    assertEquals(1, activatingActivities.size());

    final ActivityInstanceRecord bndRec = activatingActivities.getFirst();
    new BoundaryEventProcessor(writer).onActivating(bInt, new ActivityContent(bndRec, REQ_ID));
    verify(batchBehavior)
        .createActivityDirectTerminatedBatch(anyLong(), any(), any(), any(), any());

    // Cleanup removes all remaining sub-definitions on host
    catchBehavior.unsubscribeEvent(hostContext(10L));
    assertEquals(0, countActivitySubs(AI_ID));
  }

  @Test
  void nonInterruptingMultipleBoundaryOrReschedulesDistinctCyclesAndEdgeFlipsIndependently() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="m1" name="noteMsg">
            <bpmn:extensionElements><orcheng:subscription correlationKey="=orderId"/></bpmn:extensionElements>
          </bpmn:message>
          <bpmn:signal id="s1" name="noteSig"/>
          <bpmn:process id="niBndProc" isExecutable="true">
            <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
            <bpmn:userTask id="t1"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:userTask>
            <bpmn:boundaryEvent id="bNi" attachedToRef="t1" cancelActivity="false">
              <bpmn:outgoing>f3</bpmn:outgoing>
              <bpmn:messageEventDefinition id="nb0" messageRef="m1"/>
              <bpmn:signalEventDefinition id="nb1" signalRef="s1"/>
              <bpmn:timerEventDefinition id="nb2">
                <bpmn:timeCycle>R3/PT5S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
              <bpmn:timerEventDefinition id="nb3">
                <bpmn:timeCycle>R3/PT60S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
              <bpmn:conditionalEventDefinition id="nb4">
                <bpmn:condition>=c1 == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
              <bpmn:conditionalEventDefinition id="nb5">
                <bpmn:condition>=c2 == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="t1" targetRef="e1"/>
            <bpmn:sequenceFlow id="f3" sourceRef="bNi" targetRef="e2"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parse(xml);
    registerDef(20L, "niBndProc", 1, process, false);
    final BpmnBoundaryEvent bNi = process.getElementById("bNi", BpmnBoundaryEvent.class);

    // c1 starts TRUE -> triggers once at activation with lastEvaluated=true; c2=false; all 6 subs survive
    seedHostAndVars(20L, "niBndProc", Map.of("orderId", "O-9", "c1", true, "c2", false));
    assertTrue(catchBehavior.subscribeBoundaryEvent(List.of(bNi), hostContext(20L)).isRight());
    assertEquals(6, countActivitySubs(AI_ID));
    assertEquals(1, activatingActivities.size());

    // Message correlates TWICE and stays alive
    final MessageSubscriptionCorrelateProcessor msgProc =
        new MessageSubscriptionCorrelateProcessor(writer);
    for (int i = 0; i < 2; i++) {
      msgProc.processRecordNew(
          mockLogRecord(
              MessageDistributeCorrelateLifeCycle.CREATE,
              300L + i,
              new MessageDistributeCorrelateRecord()
                  .setDistributeMessageSubscriptionId(300L + i)
                  .setMessageName("noteMsg")
                  .setCorrelationKey("O-9")
                  .setProcessInstanceId(PI_ID)
                  .setTenantId("t1")));
    }
    assertEquals(3, activatingActivities.size());

    // Signal correlates TWICE and stays alive
    final SignalSubscriptionCorrelateProcessor sigProc =
        new SignalSubscriptionCorrelateProcessor(writer);
    for (int i = 0; i < 2; i++) {
      sigProc.processRecordNew(
          mockLogRecord(
              SignalDistributeCorrelateLifeCycle.CREATE,
              310L + i,
              new SignalDistributeCorrelateRecord()
                  .setDistributeSignalSubscriptionId(310L + i)
                  .setSignalName("noteSig")
                  .setProcessInstanceId(PI_ID)
                  .setTenantId("t1")));
    }
    assertEquals(5, activatingActivities.size());
    assertEquals(6, countActivitySubs(AI_ID));

    // Dual timeCycle timers reschedule with THEIR OWN period (index 2 = 5s, index 3 = 60s)
    final List<TimerEventRecord> timers = new ArrayList<>();
    realRepo
        .timerEventRepository()
        .visitorActivityTimerByActivityInstanceId(
            AI_ID,
            t -> {
              timers.add(copyTimer(t));
              return true;
            });
    assertEquals(2, timers.size());
    final TimerEventRecord fast =
        timers.stream().filter(t -> t.getEventDefinitionIndex() == 2).findFirst().orElseThrow();
    final TimerEventRecord slow =
        timers.stream().filter(t -> t.getEventDefinitionIndex() == 3).findFirst().orElseThrow();
    assertEquals(5_000L, fast.getDueDate() - nowMillis.get());
    assertEquals(60_000L, slow.getDueDate() - nowMillis.get());

    new TimerTriggerProcessor(writer)
        .processRecord(mockLogRecord(TimerLifeCycle.TRIGGER, fast.getTimerId(), fast));
    new TimerTriggerProcessor(writer)
        .processRecord(mockLogRecord(TimerLifeCycle.TRIGGER, slow.getTimerId(), slow));
    assertEquals(7, activatingActivities.size());

    final List<TimerEventRecord> nextTimers = new ArrayList<>();
    realRepo
        .timerEventRepository()
        .visitorActivityTimerByActivityInstanceId(
            AI_ID,
            t -> {
              nextTimers.add(copyTimer(t));
              return true;
            });
    final TimerEventRecord fastNext =
        nextTimers.stream().filter(t -> t.getEventDefinitionIndex() == 2).findFirst().orElseThrow();
    final TimerEventRecord slowNext =
        nextTimers.stream().filter(t -> t.getEventDefinitionIndex() == 3).findFirst().orElseThrow();
    assertEquals(5_000L, fastNext.getDueDate() - fast.getDueDate());
    assertEquals(60_000L, slowNext.getDueDate() - slow.getDueDate());

    // Dual Conditionals flip independently: c1 stays true (no trigger), c2 false->true (1 trigger)
    varBehavior.resetBatchCache();
    seedHostAndVars(20L, "niBndProc", Map.of("orderId", "O-9", "c1", true, "c2", true));
    new ConditionalEvaluateProcessor(writer)
        .processRecord(
            mockLogRecord(
                null,
                320L,
                new ConditionalEvaluateRecord()
                    .setProcessInstanceId(PI_ID)
                    .setChangedScopeId(PI_ID)
                    .setChangedVarKeys(List.of("c1", "c2"))));
    assertEquals(8, activatingActivities.size());

    // Full cleanup when host exits
    catchBehavior.unsubscribeEvent(hostContext(20L));
    assertEquals(0, countActivitySubs(AI_ID));
    verify(incidentBehavior, never()).createActivityIncident(any(), any(), any());
  }

  private int countActivitySubs(final long aiId) {
    final int[] count = {0};
    realRepo.messageEventRepository().visitorActivityMessageByActivityInstanceId(aiId, _ -> { count[0]++; return true; });
    realRepo.signalEventRepository().visitorActivitySignalByActivityInstanceId(aiId, _ -> { count[0]++; return true; });
    realRepo.timerEventRepository().visitorActivityTimerByActivityInstanceId(aiId, _ -> { count[0]++; return true; });
    realRepo.conditionalEventRepository().visitorByActivityInstanceId(aiId, _ -> { count[0]++; return true; });
    return count[0];
  }

  private void seedHostAndVars(
      final long defId, final String defKey, final Map<String, Object> processVars) {
    final ActivityInstanceRecord host =
        new ActivityInstanceRecord()
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(defKey)
            .setProcessInstanceId(PI_ID)
            .setRootProcessInstanceId(PI_ID)
            .setParentActivityInstanceId(PI_ID)
            .setActivityInstanceId(AI_ID)
            .setActivityDefinitionKey("t1")
            .setState(ActivityInstanceState.ACTIVE)
            .setTenantId("t1");
    realRepo.instanceRepository().save(AI_ID, host);
    realRepo
        .variableRepository()
        .addOrUpdate(
            PI_ID,
            new VariableRecord()
                .setScopId(PI_ID)
                .setParentScopId(PI_ID)
                .setProcessDefinitionId(defId)
                .setProcessInstanceId(PI_ID)
                .setVariables(processVars));
  }

  private ActivityContent hostContext(final long defId) {
    return new ActivityContent(realRepo.instanceRepository().getRecord(AI_ID), REQ_ID);
  }

  private ProcessDefinitionRecord registerDef(
      final long defId,
      final String key,
      final int version,
      final BpmnProcess process,
      final boolean suspended) {
    final ProcessDefinitionRecord def =
        new ProcessDefinitionRecord()
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(key)
            .setProcessDefinitionVersion(version)
            .setSuspension(suspended)
            .setTenantId("t1");
    latestDefs.put(defId, def);
    latestByKey.put(key + "|t1", def);
    runtimes.put(defId, new ProcessDefinitionRuntime(process, def));
    return def;
  }

  private BpmnProcess parse(final String xml) {
    final BpmnModelInstance model =
        Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    return new BpmnTransformer(scriptEngine).transformDefinitions(model).getFirst();
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue<T>> BusinessLogRecord<T> mockLogRecord(
      final ValueLifeCycle lc, final long key, final T value) {
    final BusinessLogRecord<T> rec = mock(BusinessLogRecord.class);
    when(rec.getKey()).thenReturn(key);
    when(rec.getRequestId()).thenReturn(REQ_ID);
    when(rec.getValue()).thenReturn(value);
    when(rec.getOperationReferenceKey()).thenReturn(-1L);
    when(rec.getBatchOperationReferenceKey()).thenReturn(-1L);
    return rec;
  }

  private static ProcessInstanceRecord copyPi(final ProcessInstanceRecord src) {
    return new ProcessInstanceRecord()
        .setProcessInstanceId(src.getProcessInstanceId())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setStartActivityDefinitionKeys(src.getStartActivityDefinitionKeys())
        .setTenantId(src.getTenantIdBuffer());
  }

  private static ActivityInstanceRecord copyAi(final ActivityInstanceRecord src) {
    return new ActivityInstanceRecord()
        .setActivityInstanceId(src.getActivityInstanceId())
        .setStartActivityInstanceId(src.getStartActivityInstanceId())
        .setStartActivityDefinitionKey(src.getStartActivityDefinitionKeyBuffer())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setActivityDefinitionType(src.getActivityDefinitionType())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setParentActivityInstanceId(src.getParentActivityInstanceId())
        .setTenantId(src.getTenantIdBuffer());
  }

  private static TimerEventRecord copyTimer(final TimerEventRecord src) {
    return new TimerEventRecord()
        .setTimerId(src.getTimerId())
        .setDueDate(src.getDueDate())
        .setRepetitions(src.getRepetitions())
        .setInterrupting(src.isInterrupting())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setActivityInstanceId(src.getActivityInstanceId())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setTimerType(src.getTimerTypeBuffer())
        .setTimerContent(src.getTimerContentBuffer())
        .setTimerElementType(src.getTimerElementType())
        .setState(src.getState())
        .setTenantId(src.getTenantIdBuffer())
        .setEventDefinitionIndex(src.getEventDefinitionIndex());
  }
}
