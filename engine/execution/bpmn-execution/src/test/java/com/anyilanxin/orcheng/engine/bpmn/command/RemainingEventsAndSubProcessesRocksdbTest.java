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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnFlowElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.processor.BatchCompensationAsyncExecutorProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.processor.BatchCompensationCleanupProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation.CompensationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ErrorPropagationPolicy;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.EscalationPropagationPolicy;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.PropagationOutcome;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ScopeEventPropagationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.CancelThrowEventHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.CompensationThrowEventHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.ErrorThrowEventHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.EscalationThrowEventHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.LinkThrowEventHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent.ThrowEventDispatcher;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.eventsubprocess.EventSubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess.TransactionSubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.processor.TimerTriggerProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.job.processor.JobThrowErrorApiProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.throwerror.JobThrowErrorRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.incident.IncidentType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.CommandApiJobValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCanceledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCompletedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationTriggeredApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.BpmnResourceRepository;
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
 * Phases 1–4 真实 RocksDB 集成测试：覆盖 Link 作用域隔离、Error/Escalation 冒泡与 Job ThrowError、
 * 事件子流程 Timer/Multiple、补偿 LIFO（同步/异步/嵌套子流程/多实例/有界批清理）与 Transaction Cancel 回滚。
 */
class RemainingEventsAndSubProcessesRocksdbTest {
  private static final int SHARD = 2;
  private static final long DEF_ID = 10L;
  private static final long PARENT_DEF_ID = 20L;
  private static final long REQ_ID = 900L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private BpmnResourceRepository bpmnRepo;
  private LogEventWriter writer;
  private Behavior behavior;
  private VariableBehavior variableBehavior;
  private IncidentBehavior incidentBehavior;
  private BatchBehavior batchBehavior;
  private CatchEventBehavior catchEventBehavior;
  private ScopeEventPropagationBehavior propagationBehavior;
  private CompensationBehavior compensationBehavior;
  private ThrowEventDispatcher throwEventDispatcher;
  private TimerDueDateChecker timerChecker;
  private ScriptEngine scriptEngine;
  private AtomicLong idSeq;
  private List<Emitted> commands;
  private List<Emitted> events;
  private List<String> incidents;
  private Map<Long, BpmnProcess> processes;

  private record Emitted(long key, ValueLifeCycle lifeCycle, UnifiedRecordValue value) {}

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("remaining-events").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", SHARD));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();
    scriptEngine = ScriptEngineFactory.createScriptEngine();

    idSeq = new AtomicLong(1000L);
    commands = new ArrayList<>();
    events = new ArrayList<>();
    incidents = new ArrayList<>();
    processes = new HashMap<>();

    bpmnRepo = mock(BpmnResourceRepository.class);
    when(bpmnRepo.getRuntime(anyLong()))
        .thenAnswer(
            inv -> {
              final long defId = inv.getArgument(0);
              final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
              when(runtime.executableProcess()).thenReturn(processes.get(defId));
              return runtime;
            });

    final BusinessRepository repoSpy = spy(realRepo);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    writer = mock(LogEventWriter.class);
    behavior = mock(Behavior.class);
    variableBehavior = mock(VariableBehavior.class);
    when(variableBehavior.scriptContext(any(ActivityContent.class))).thenReturn(Map::of);
    when(variableBehavior.getDirectVariable(any())).thenReturn(Map.of());

    incidentBehavior = mock(IncidentBehavior.class);
    doAnswer(
            inv -> {
              incidents.add(inv.getArgument(2));
              return null;
            })
        .when(incidentBehavior)
        .createActivityIncident(any(), any(), any());

    timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);

    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.millis()).thenReturn(10_000L);
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(SHARD, idSeq.incrementAndGet()));

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final UnifiedRecordValue val = inv.getArgument(3);
              final UnifiedRecordValue copy = cloneIfPossible(val);
              commands.add(new Emitted(key, lc, copy));
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final UnifiedRecordValue val = inv.getArgument(3);
              final UnifiedRecordValue copy = cloneIfPossible(val);
              events.add(new Emitted(key, lc, copy));
              if (lc instanceof final CompensationSubscriptionLifeCycle compLc
                  && copy instanceof final CompensationSubscriptionRecord compRec) {
                applyCompensationEvent(compLc, key, compRec);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    final JobBehavior jobBehavior = mock(JobBehavior.class);
    batchBehavior = new BatchBehavior(writer);
    catchEventBehavior = new CatchEventBehavior(writer, variableBehavior, timerChecker, jobBehavior);
    propagationBehavior =
        new ScopeEventPropagationBehavior(writer, variableBehavior, incidentBehavior);
    compensationBehavior = new CompensationBehavior(writer, variableBehavior, batchBehavior);
    throwEventDispatcher =
        new ThrowEventDispatcher(
            List.of(
                new LinkThrowEventHandler(writer),
                new ErrorThrowEventHandler(propagationBehavior, variableBehavior),
                new EscalationThrowEventHandler(propagationBehavior, variableBehavior),
                new CompensationThrowEventHandler(compensationBehavior, variableBehavior),
                new CancelThrowEventHandler(writer, repoSpy.instanceRepository(), batchBehavior)),
            new com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent
                .TerminateThrowEventHandler(batchBehavior));

    when(behavior.batchBehavior()).thenReturn(batchBehavior);
    when(behavior.catchEvent()).thenReturn(catchEventBehavior);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.scopeEventPropagationBehavior()).thenReturn(propagationBehavior);
    when(behavior.compensationBehavior()).thenReturn(compensationBehavior);
    when(behavior.throwEventDispatcher()).thenReturn(throwEventDispatcher);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  // ==================== Phase 1: Link 作用域隔离 ====================

  @Test
  void linkIntermediateThrowMatchesSameScopeOnlyAndIsolatesSubProcessLinks() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procLink" isExecutable="true">
            <bpmn:startEvent id="s1"/>
            <bpmn:sequenceFlow id="f1" sourceRef="s1" targetRef="throwRoot"/>
            <bpmn:intermediateThrowEvent id="throwRoot">
              <bpmn:linkEventDefinition id="ld1" name="JUMP"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateCatchEvent id="catchRoot">
              <bpmn:linkEventDefinition id="ld2" name="JUMP"/>
            </bpmn:intermediateCatchEvent>
            <bpmn:sequenceFlow id="f2" sourceRef="catchRoot" targetRef="endRoot"/>
            <bpmn:endEvent id="endRoot"/>
            <bpmn:subProcess id="sub1">
              <bpmn:startEvent id="ss1"/>
              <bpmn:intermediateThrowEvent id="throwSub">
                <bpmn:linkEventDefinition id="ld3" name="JUMP"/>
              </bpmn:intermediateThrowEvent>
              <bpmn:intermediateCatchEvent id="catchSub">
                <bpmn:linkEventDefinition id="ld4" name="JUMP"/>
              </bpmn:intermediateCatchEvent>
            </bpmn:subProcess>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procLink", -1L);
    final ActivityInstanceRecord subRec =
        createActivity(piId, piId, DEF_ID, "procLink", "sub1", BpmnElementType.SUB_PROCESS);

    // 根流程抛出 -> 必须命中 catchRoot，而非 catchSub
    final ActivityInstanceRecord rootThrowRec =
        createActivity(
            piId, piId, DEF_ID, "procLink", "throwRoot", BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent rootThrow =
        process.getElementById("throwRoot", BpmnIntermediateThrowEvent.class);
    final Either<String, Boolean> rootRes =
        throwEventDispatcher.dispatchIntermediateThrow(
            rootThrow, new ActivityContent(rootThrowRec, REQ_ID));
    assertTrue(rootRes.isRight() && Boolean.TRUE.equals(rootRes.get()));
    assertEquals(1, commands.size());
    assertEquals(
        "catchRoot", ((ActivityInstanceRecord) commands.getFirst().value()).getActivityDefinitionKey());

    // 子流程抛出 -> 必须命中 catchSub，而非 catchRoot
    commands.clear();
    final ActivityInstanceRecord subThrowRec =
        createActivity(
            piId,
            subRec.getActivityInstanceId(),
            DEF_ID,
            "procLink",
            "throwSub",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent subThrow =
        process.getElementById("throwSub", BpmnIntermediateThrowEvent.class);
    final Either<String, Boolean> subRes =
        throwEventDispatcher.dispatchIntermediateThrow(
            subThrow, new ActivityContent(subThrowRec, REQ_ID));
    assertTrue(subRes.isRight() && Boolean.TRUE.equals(subRes.get()));
    assertEquals(1, commands.size());
    assertEquals(
        "catchSub", ((ActivityInstanceRecord) commands.getFirst().value()).getActivityDefinitionKey());
  }

  // ==================== Phase 2: Error / Escalation 传播与 Job ThrowError ====================

  @Test
  void errorPropagationPrefersEspOverBoundaryExactCodeOverCatchAllAndCrossesCallActivity() {
    // 父流程: callActivity 带 catch-all 错误边界
    final String parentXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:error id="errAll" name="all"/>
          <bpmn:process id="parentProc" isExecutable="true">
            <bpmn:startEvent id="ps"/>
            <bpmn:callActivity id="callChild" calledElement="childProc"/>
            <bpmn:boundaryEvent id="bParentAll" attachedToRef="callChild">
              <bpmn:errorEventDefinition id="ped1"/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="pe"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    // 子流程: 内嵌子流程含 Error ESP(精确 E1) + 外层 catch-all 边界
    final String childXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:error id="errE1" name="e1" errorCode="E1"/>
          <bpmn:error id="errE2" name="e2" errorCode="E2"/>
          <bpmn:process id="childProc" isExecutable="true">
            <bpmn:startEvent id="cs"/>
            <bpmn:subProcess id="sub">
              <bpmn:startEvent id="ss"/>
              <bpmn:serviceTask id="svc"/>
              <bpmn:endEvent id="errEndE1">
                <bpmn:errorEventDefinition id="eed1" errorRef="errE1"/>
              </bpmn:endEvent>
              <bpmn:subProcess id="espE1" triggeredByEvent="true">
                <bpmn:startEvent id="espStartE1">
                  <bpmn:errorEventDefinition id="espd1" errorRef="errE1"/>
                </bpmn:startEvent>
                <bpmn:endEvent id="espEnd"/>
              </bpmn:subProcess>
            </bpmn:subProcess>
            <bpmn:boundaryEvent id="bSubAll" attachedToRef="sub">
              <bpmn:errorEventDefinition id="bsed1"/>
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="bSubE2" attachedToRef="sub">
              <bpmn:errorEventDefinition id="bsed2" errorRef="errE2"/>
            </bpmn:boundaryEvent>
          </bpmn:process>
        </bpmn:definitions>
        """;
    parseProcess(PARENT_DEF_ID, parentXml);
    final BpmnProcess childProc = parseProcess(DEF_ID, childXml);

    final long parentPiId = createProcessInstance(PARENT_DEF_ID, "parentProc", -1L);
    final ActivityInstanceRecord callAct =
        createActivity(
            parentPiId, parentPiId, PARENT_DEF_ID, "parentProc", "callChild", BpmnElementType.CALL_ACTIVITY);
    final long childPiId =
        createProcessInstance(DEF_ID, "childProc", callAct.getActivityInstanceId());
    final ActivityInstanceRecord subRec =
        createActivity(childPiId, childPiId, DEF_ID, "childProc", "sub", BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord svcRec =
        createActivity(
            childPiId,
            subRec.getActivityInstanceId(),
            DEF_ID,
            "childProc",
            "svc",
            BpmnElementType.SERVICE_TASK);

    // 1. E1 优先命中同作用域内的 Error ESP，而非 sub 上的 catch-all 边界
    final PropagationOutcome o1 =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            new ActivityContent(svcRec, REQ_ID),
            "E1",
            "boom1",
            null,
            true);
    assertEquals(PropagationOutcome.CAUGHT_INTERRUPTING, o1);
    assertEquals(
        "espE1", ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());

    // 2. E2 命中 sub 边界的精确码 bSubE2，优先于 catch-all bSubAll
    commands.clear();
    final PropagationOutcome o2 =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            new ActivityContent(svcRec, REQ_ID),
            "E2",
            "boom2",
            null,
            true);
    assertEquals(PropagationOutcome.CAUGHT_INTERRUPTING, o2);
    assertEquals(
        "bSubE2", ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());

    // 3. JobThrowErrorApiProcessor 抛出 E999 -> 经 Job 取消并冒泡至 sub 的 catch-all bSubAll
    commands.clear();
    final long jobId = Protocol.encodeShardId(SHARD, idSeq.incrementAndGet());
    final JobRecord job =
        new JobRecord()
            .setJobId(jobId)
            .setJobType("pay")
            .setJobKind(
                com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType.ACTIVITY)
            .setProcessInstanceId(childPiId)
            .setActivityInstanceId(svcRec.getActivityInstanceId())
            .setProcessDefinitionId(DEF_ID)
            .setProcessDefinitionKey("childProc")
            .setActivityDefinitionKey("svc")
            .setState(JobState.ACTIVE);
    realRepo.jobRepository().save(jobId, job);
    final JobThrowErrorApiProcessor jobProcessor = new JobThrowErrorApiProcessor(writer);
    final JobThrowErrorRequestRecord req =
        new JobThrowErrorRequestRecord()
            .setJobId(jobId)
            .setErrorCode("E999")
            .setErrorMessage("gateway fail");
    final BusinessLogRecord<JobThrowErrorRequestRecord> logRec = mock(BusinessLogRecord.class);
    when(logRec.getValue()).thenReturn(req);
    when(logRec.getRequestId()).thenReturn(REQ_ID);
    when(logRec.getValueState()).thenReturn(CommandApiJobValueLifeCycle.THROW_ERROR_REQUEST);
    jobProcessor.innerProcessRecord(logRec, job);
    assertTrue(commands.stream().anyMatch(c -> c.lifeCycle() == JobLifeCycle.CANCELING));
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .anyMatch(
                c ->
                    "bSubAll"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));

    // 4. 在没有 bSubAll 的流程中跨 CallActivity 冒泡到父流程 callChild 边界 bParentAll
    final BpmnContainer subEl = childProc.getElementById("sub", BpmnContainer.class);
    subEl.getBoundaryEvents().clear();
    commands.clear();
    final PropagationOutcome o4 =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            new ActivityContent(svcRec, REQ_ID),
            "E_CROSS",
            "cross",
            null,
            true);
    assertEquals(PropagationOutcome.CAUGHT_INTERRUPTING, o4);
    assertEquals(
        "bParentAll",
        ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());

    // 5. 完全未捕获的 Error -> UNHANDLED_ERROR_EVENT Incident
    final BpmnActivity callEl =
        processes.get(PARENT_DEF_ID).getElementById("callChild", BpmnActivity.class);
    callEl.getBoundaryEvents().clear();
    incidents.clear();
    final PropagationOutcome o5 =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            new ActivityContent(svcRec, REQ_ID),
            "E_UNHANDLED",
            "fatal",
            null,
            true);
    assertEquals(PropagationOutcome.UNHANDLED_INCIDENT, o5);
    assertEquals(1, incidents.size());
    assertTrue(incidents.getFirst().startsWith("UNHANDLED_ERROR_EVENT:"));
  }

  @Test
  void escalationSupportsInterruptingNonInterruptingAndSilentUnhandled() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:escalation id="escWarn" name="warn" escalationCode="WARN"/>
          <bpmn:process id="procEsc" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:subProcess id="sub">
              <bpmn:startEvent id="ss"/>
              <bpmn:intermediateThrowEvent id="throwWarn">
                <bpmn:escalationEventDefinition id="ed1" escalationRef="escWarn"/>
              </bpmn:intermediateThrowEvent>
              <bpmn:endEvent id="endEsc"/>
            </bpmn:subProcess>
            <bpmn:boundaryEvent id="bWarnNI" attachedToRef="sub" cancelActivity="false">
              <bpmn:escalationEventDefinition id="bed1" escalationRef="escWarn"/>
            </bpmn:boundaryEvent>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procEsc", -1L);
    final ActivityInstanceRecord subRec =
        createActivity(piId, piId, DEF_ID, "procEsc", "sub", BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord throwRec =
        createActivity(
            piId,
            subRec.getActivityInstanceId(),
            DEF_ID,
            "procEsc",
            "throwWarn",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);

    // 1. 非中断升级抛出 -> 返回 CAUGHT_NON_INTERRUPTING，抛出者继续完成
    final BpmnIntermediateThrowEvent throwEl =
        process.getElementById("throwWarn", BpmnIntermediateThrowEvent.class);
    final Either<String, Boolean> res =
        throwEventDispatcher.dispatchIntermediateThrow(throwEl, new ActivityContent(throwRec, REQ_ID));
    assertTrue(res.isRight() && Boolean.TRUE.equals(res.get()));
    assertEquals(
        "bWarnNI", ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());

    // 2. 未匹配升级码 -> 静默忽略（无 Incident）
    incidents.clear();
    commands.clear();
    final PropagationOutcome unhandled =
        propagationBehavior.propagate(
            EscalationPropagationPolicy.INSTANCE,
            new ActivityContent(throwRec, REQ_ID),
            "UNKNOWN_ESC",
            "ignored",
            null,
            false);
    assertEquals(PropagationOutcome.UNHANDLED_SILENT, unhandled);
    assertTrue(incidents.isEmpty());
    assertTrue(commands.isEmpty());
  }

  // ==================== Phase 3: Event SubProcess Timer & Multiple ====================

  @Test
  void eventSubProcessTimerCycleReschedulesOnNonInterruptingAndCancelsOnInterrupting() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procEspTimer" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:userTask id="t"/>
            <bpmn:endEvent id="e"/>
            <bpmn:subProcess id="espNI" triggeredByEvent="true">
              <bpmn:startEvent id="espTimerNI" isInterrupting="false">
                <bpmn:timerEventDefinition id="td1">
                  <bpmn:timeCycle>R3/PT10S</bpmn:timeCycle>
                </bpmn:timerEventDefinition>
              </bpmn:startEvent>
              <bpmn:endEvent id="ee1"/>
            </bpmn:subProcess>
            <bpmn:subProcess id="espI" triggeredByEvent="true">
              <bpmn:startEvent id="espTimerI" isInterrupting="true">
                <bpmn:timerEventDefinition id="td2">
                  <bpmn:timeDuration>PT30S</bpmn:timeDuration>
                </bpmn:timerEventDefinition>
              </bpmn:startEvent>
              <bpmn:endEvent id="ee2"/>
            </bpmn:subProcess>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procEspTimer", -1L);
    final ActivityInstanceRecord procScope =
        createActivity(piId, piId, DEF_ID, "procEspTimer", "procEspTimer", BpmnElementType.PROCESS);
    final Either<String, Boolean> subRes =
        catchEventBehavior.subscribeEventSubProcesses(
            process, new ActivityContent(procScope, REQ_ID));
    assertTrue(subRes.isRight() && Boolean.TRUE.equals(subRes.get()));

    // 应创建 2 个 EVENT_SUB_PROCESS 类型定时器
    final List<Emitted> timerEvents =
        events.stream().filter(e -> e.lifeCycle() == TimerLifeCycle.CREATED).toList();
    assertEquals(2, timerEvents.size());
    for (final Emitted te : timerEvents) {
      final TimerEventRecord tr = (TimerEventRecord) te.value();
      assertEquals(TimerElementType.EVENT_SUB_PROCESS, tr.getTimerElementType());
      realRepo.timerEventRepository().save(tr.getTimerId(), tr);
    }

    // 触发非中断 cycle 定时器 -> 激活 espNI 且重调度（TimerLifeCycle.TRIGGERED + 新建 CREATED）
    final TimerTriggerProcessor timerProcessor = new TimerTriggerProcessor(writer);
    final TimerEventRecord niTimer =
        timerEvents.stream()
            .map(e -> (TimerEventRecord) e.value())
            .filter(t -> "espTimerNI".equals(t.getActivityDefinitionKey()))
            .findFirst()
            .orElseThrow();
    events.clear();
    commands.clear();
    final BusinessLogRecord<TimerEventRecord> trigRec = mock(BusinessLogRecord.class);
    when(trigRec.getValue()).thenReturn(niTimer);
    when(trigRec.getRequestId()).thenReturn(REQ_ID);
    timerProcessor.processRecord(trigRec);
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .anyMatch(
                c ->
                    "espNI"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));
    assertTrue(events.stream().anyMatch(e -> e.lifeCycle() == TimerLifeCycle.CREATED));

    // 取消事件子流程订阅 -> 全部定时器进入 CANCELED 事件
    commands.clear();
    events.clear();
    catchEventBehavior.unsubscribeEventSubProcesses(procScope.getActivityInstanceId(), REQ_ID);
    assertTrue(events.stream().anyMatch(e -> e.lifeCycle() == TimerLifeCycle.CANCELED));
  }

  // ==================== Phase 4: 补偿 LIFO / 嵌套 / 异步 / 有界清理 / Transaction Cancel ====================

  @Test
  void syncCompensationHandlesNestedDefaultSubProcessInStrictLifoOrder() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procCompNested" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:subProcess id="subInner">
              <bpmn:startEvent id="ss"/>
              <bpmn:serviceTask id="taskB"/>
              <bpmn:boundaryEvent id="bcB" attachedToRef="taskB">
                <bpmn:compensateEventDefinition id="cdB"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compB" isForCompensation="true"/>
              <bpmn:serviceTask id="taskC"/>
              <bpmn:boundaryEvent id="bcC" attachedToRef="taskC">
                <bpmn:compensateEventDefinition id="cdC"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compC" isForCompensation="true"/>
              <bpmn:endEvent id="se"/>
              <bpmn:association id="a2" associationDirection="One" sourceRef="bcB" targetRef="compB"/>
              <bpmn:association id="a3" associationDirection="One" sourceRef="bcC" targetRef="compC"/>
            </bpmn:subProcess>
            <bpmn:intermediateThrowEvent id="throwComp">
              <bpmn:compensateEventDefinition id="tcd" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procCompNested", -1L);
    // 顺序完成: taskA(1) -> subInner[taskB(2), taskC(3)] -> subInner(4)
    final ActivityInstanceRecord recA =
        createActivity(piId, piId, DEF_ID, "procCompNested", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(recA, REQ_ID));

    final ActivityInstanceRecord recSub =
        createActivity(
            piId, piId, DEF_ID, "procCompNested", "subInner", BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord recB =
        createActivity(
            piId,
            recSub.getActivityInstanceId(),
            DEF_ID,
            "procCompNested",
            "taskB",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(recB, REQ_ID));
    final ActivityInstanceRecord recC =
        createActivity(
            piId,
            recSub.getActivityInstanceId(),
            DEF_ID,
            "procCompNested",
            "taskC",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(recC, REQ_ID));
    compensationBehavior.registerIfCompensable(new ActivityContent(recSub, REQ_ID));

    // 发起同步补偿 -> 严格 LIFO 顺序: compC -> compB -> compA -> COMPLETING(throwComp)
    final ActivityInstanceRecord throwRec =
        createActivity(
            piId,
            piId,
            DEF_ID,
            "procCompNested",
            "throwComp",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent throwEl =
        process.getElementById("throwComp", BpmnIntermediateThrowEvent.class);

    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwRec, REQ_ID), throwEl.getCompensation(), null));
    final ActivityInstanceRecord compC = persistLastActivating("compC");

    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compC, REQ_ID)));
    final ActivityInstanceRecord compB = persistLastActivating("compB");

    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compB, REQ_ID)));
    final ActivityInstanceRecord compA = persistLastActivating("compA");

    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compA, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwRec.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));
  }

  @Test
  void asyncCompensationBatchHandlesZeroSeqAndBoundedCleanupCancelsInChunks() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procCompAsync" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:intermediateThrowEvent id="throwAsync">
              <bpmn:compensateEventDefinition id="tcd" waitForCompletion="false"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procCompAsync", -1L);
    // 注册 3 条订阅（首条 completionSeq=0）
    for (int i = 0; i < 3; i++) {
      final ActivityInstanceRecord r =
          createActivity(
              piId, piId, DEF_ID, "procCompAsync", "taskA", BpmnElementType.SERVICE_TASK);
      compensationBehavior.registerIfCompensable(new ActivityContent(r, REQ_ID));
    }

    final ActivityInstanceRecord throwRec =
        createActivity(
            piId,
            piId,
            DEF_ID,
            "procCompAsync",
            "throwAsync",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent throwEl =
        process.getElementById("throwAsync", BpmnIntermediateThrowEvent.class);

    // waitForCompletion=false -> 返回 false（不等待），发出 1 条 ACTIVATE_COMPENSATION_ASYNC 批（currentExecutionId=-1）
    commands.clear();
    assertFalse(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwRec, REQ_ID), throwEl.getCompensation(), null));
    final ProcessInstanceBatchRecord initialBatch =
        (ProcessInstanceBatchRecord)
            commands.stream()
                .filter(c -> c.lifeCycle() == ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC)
                .findFirst()
                .orElseThrow()
                .value();
    assertEquals(-1L, initialBatch.getCurrentExecutionId());

    // 逐轮执行批处理器直到 BATCH_COMPLETED：3 条订阅（含 seq=0）全部应被激活
    final BatchCompensationAsyncExecutorProcessor asyncExec =
        new BatchCompensationAsyncExecutorProcessor(writer);
    ProcessInstanceBatchRecord cursor = initialBatch;
    int triggeredHandlers = 0;
    for (int round = 0; round < 5; round++) {
      commands.clear();
      events.clear();
      final BusinessLogRecord<ProcessInstanceBatchRecord> lr = mock(BusinessLogRecord.class);
      when(lr.getValue()).thenReturn(cursor);
      when(lr.getRequestId()).thenReturn(REQ_ID);
      asyncExec.processRecord(lr);
      triggeredHandlers +=
          (int)
              commands.stream()
                  .filter(c -> c.value() instanceof ActivityInstanceRecord)
                  .count();
      final var nextCmd =
          commands.stream()
              .filter(c -> c.lifeCycle() == ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC)
              .findFirst();
      if (nextCmd.isEmpty()) {
        assertTrue(
            events.stream()
                .anyMatch(e -> e.lifeCycle() == ProcessInstanceBatchState.BATCH_COMPLETED));
        break;
      }
      cursor = (ProcessInstanceBatchRecord) nextCmd.get().value();
    }
    assertEquals(3, triggeredHandlers);

    // 大批量有界清理测试：120 条订阅经 CLEANUP_COMPENSATION 分 3 轮（50/50/20）清完
    final long cleanupPi = createProcessInstance(DEF_ID, "procCompAsync", -1L);
    for (int i = 0; i < 120; i++) {
      final long sid = Protocol.encodeShardId(SHARD, idSeq.incrementAndGet());
      applyCompensationEvent(
          CompensationSubscriptionLifeCycle.CREATED,
          sid,
          new CompensationSubscriptionRecord()
              .setCompensationSubscriptionId(sid)
              .setProcessInstanceId(cleanupPi)
              .setProcessDefinitionId(DEF_ID)
              .setProcessDefinitionKey("procCompAsync")
              .setScopeActivityInstanceId(cleanupPi)
              .setCompensableActivityInstanceId(sid + 10_000L)
              .setCompensableActivityDefinitionKey("taskA")
              .setCompensationHandlerId("compA")
              .setHandlerType(CompensationHandlerType.BOUNDARY_HANDLER)
              .setCompletionSeq(i)
              .setWaitForCompletion(true)
              .setState(CompensationSubscriptionLifeCycle.CREATED));
    }
    final BatchCompensationCleanupProcessor cleanupExec =
        new BatchCompensationCleanupProcessor(writer);
    final ProcessInstanceBatchRecord cleanBatch =
        new ProcessInstanceBatchRecord()
            .setBatchId(99L)
            .setRequestId(REQ_ID)
            .setBatchValueType(ValueType.COMPENSATION_SUBSCRIPTION)
            .setBatchLifeCycle(CompensationSubscriptionLifeCycle.CANCELED)
            .setBatchBusinessId(cleanupPi)
            .setBatchType(
                com.anyilanxin.orcheng.protocol.business.record.command.processinstance
                    .BatchBusinessType.PROCESS_INSTANCE);
    int rounds = 0;
    while (realRepo.compensationEventRepository().hasAnyForProcessInstance(cleanupPi)) {
      rounds++;
      assertTrue(rounds <= 5, "cleanup must converge in bounded batches");
      final BusinessLogRecord<ProcessInstanceBatchRecord> lr = mock(BusinessLogRecord.class);
      when(lr.getValue()).thenReturn(cleanBatch);
      when(lr.getRequestId()).thenReturn(REQ_ID);
      cleanupExec.processRecord(lr);
    }
    assertEquals(3, rounds);
  }

  @Test
  void transactionCancelRollbackCompensatesThenFiresCancelBoundary() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procTx" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:transaction id="tx">
              <bpmn:startEvent id="ts"/>
              <bpmn:serviceTask id="book"/>
              <bpmn:boundaryEvent id="bcBook" attachedToRef="book">
                <bpmn:compensateEventDefinition id="cdBook"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="cancelBook" isForCompensation="true"/>
              <bpmn:endEvent id="cancelEnd">
                <bpmn:cancelEventDefinition id="canEnd"/>
              </bpmn:endEvent>
              <bpmn:association id="a1" associationDirection="One" sourceRef="bcBook" targetRef="cancelBook"/>
            </bpmn:transaction>
            <bpmn:boundaryEvent id="txCancelBoundary" attachedToRef="tx">
              <bpmn:cancelEventDefinition id="canBound"/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="afterCancel"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procTx", -1L);
    final ActivityInstanceRecord txRec =
        createActivity(piId, piId, DEF_ID, "procTx", "tx", BpmnElementType.TRANSACTION);
    final ActivityInstanceRecord bookRec =
        createActivity(
            piId,
            txRec.getActivityInstanceId(),
            DEF_ID,
            "procTx",
            "book",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(bookRec, REQ_ID));

    // CancelEndEvent 抛出 -> 发起 TransactionCancelBatch
    final ActivityInstanceRecord cancelEndRec =
        createActivity(
            piId,
            txRec.getActivityInstanceId(),
            DEF_ID,
            "procTx",
            "cancelEnd",
            BpmnElementType.END_EVENT);
    final BpmnEndEvent cancelEndEl = process.getElementById("cancelEnd", BpmnEndEvent.class);
    commands.clear();
    final Either<String, Boolean> throwRes =
        throwEventDispatcher.dispatchEndThrow(cancelEndEl, new ActivityContent(cancelEndRec, REQ_ID));
    assertTrue(throwRes.isRight() && Boolean.FALSE.equals(throwRes.get()));
    final ProcessInstanceBatchRecord cancelBatch =
        (ProcessInstanceBatchRecord)
            commands.stream()
                .filter(c -> c.value() instanceof ProcessInstanceBatchRecord)
                .findFirst()
                .orElseThrow()
                .value();
    assertTrue(
        BatchBehavior.isTransactionCancelBatch(cancelBatch, realRepo.instanceRepository()));

    // 批完成后进入 startTransactionCancelCompensation -> 激活 cancelBook
    commands.clear();
    compensationBehavior.startTransactionCancelCompensation(new ActivityContent(txRec, REQ_ID));
    final ActivityInstanceRecord cancelBookRec = persistLastActivating("cancelBook");

    // cancelBook 完成后 -> 触发 txCancelBoundary
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(cancelBookRec, REQ_ID)));
    assertEquals(
        "txCancelBoundary",
        ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());
  }

  // ==================== 复审回归测试（#26 必补 4 场景 + Cancel 嵌套子流程） ====================

  @Test
  void compensationEventSubProcessDoesNotInterruptSiblingsAndResumesThrow() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procCompEsp" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:subProcess id="subComp">
              <bpmn:startEvent id="ss"/>
              <bpmn:serviceTask id="work"/>
              <bpmn:endEvent id="se"/>
              <bpmn:subProcess id="compEsp" triggeredByEvent="true">
                <bpmn:startEvent id="compStart">
                  <bpmn:compensateEventDefinition id="csd"/>
                </bpmn:startEvent>
                <bpmn:endEvent id="ce"/>
              </bpmn:subProcess>
            </bpmn:subProcess>
            <bpmn:serviceTask id="sibling"/>
            <bpmn:intermediateThrowEvent id="throwComp">
              <bpmn:compensateEventDefinition id="tcd" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procCompEsp", -1L);
    final ActivityInstanceRecord subRec =
        createActivity(piId, piId, DEF_ID, "procCompEsp", "subComp", BpmnElementType.SUB_PROCESS);
    // 模拟 subComp 已完成并被活跃表移除
    compensationBehavior.registerIfCompensable(new ActivityContent(subRec, REQ_ID));
    deleteActivity(subRec);

    // 存在活跃兄弟节点
    final ActivityInstanceRecord sibling =
        createActivity(piId, piId, DEF_ID, "procCompEsp", "sibling", BpmnElementType.SERVICE_TASK);
    final ActivityInstanceRecord throwRec =
        createActivity(
            piId,
            piId,
            DEF_ID,
            "procCompEsp",
            "throwComp",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent throwEl =
        process.getElementById("throwComp", BpmnIntermediateThrowEvent.class);

    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwRec, REQ_ID), throwEl.getCompensation(), null));
    final ActivityInstanceRecord compEspRec = persistLastActivating("compEsp");

    // 装配 EventSubProcessElementProcessor：onActivating 不得走中断批误杀兄弟节点
    final ActivityInstanceBehavior actBehavior = mock(ActivityInstanceBehavior.class);
    final InputOutputBehavior ioBehavior = mock(InputOutputBehavior.class);
    when(ioBehavior.createActivityInput(any(), any())).thenReturn(Either.right(true));
    when(ioBehavior.createActivityOutput(any(), any())).thenReturn(Either.right(true));
    when(behavior.activityInstanceBehavior()).thenReturn(actBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(ioBehavior);

    final EventSubProcessElementProcessor espProcessor =
        new EventSubProcessElementProcessor(writer);
    final BpmnContainer compEspEl = process.getElementById("compEsp", BpmnContainer.class);
    commands.clear();
    espProcessor.onActivating(compEspEl, new ActivityContent(compEspRec, REQ_ID));
    assertTrue(
        commands.stream().noneMatch(c -> c.value() instanceof ProcessInstanceBatchRecord),
        "Compensation ESP must NOT trigger interrupt batch");
    assertNotNull(realRepo.instanceRepository().getRecord(sibling.getActivityInstanceId()));

    // onCompleted 必须回调补偿协调器并恢复等待中的 throwComp
    commands.clear();
    espProcessor.onCompleted(compEspEl, new ActivityContent(compEspRec, REQ_ID));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwRec.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));
    assertTrue(realRepo.compensationEventRepository().findTriggeredByHandlerActivity(compEspRec.getActivityInstanceId()).isEmpty());
  }

  @Test
  void asyncCompensationCompletesTopLevelProcessAndRespectsTransactionCancelRollback() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procAsyncEdge" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:intermediateThrowEvent id="throwAsync">
              <bpmn:compensateEventDefinition id="tcd" waitForCompletion="false"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:transaction id="tx">
              <bpmn:startEvent id="ts"/>
              <bpmn:serviceTask id="book"/>
              <bpmn:boundaryEvent id="bcBook" attachedToRef="book">
                <bpmn:compensateEventDefinition id="cdBook"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="cancelBook" isForCompensation="true"/>
              <bpmn:subProcess id="txInner">
                <bpmn:startEvent id="tis"/>
                <bpmn:endEvent id="nestedCancelEnd">
                  <bpmn:cancelEventDefinition id="nced"/>
                </bpmn:endEvent>
              </bpmn:subProcess>
              <bpmn:association id="a2" associationDirection="One" sourceRef="bcBook" targetRef="cancelBook"/>
            </bpmn:transaction>
            <bpmn:boundaryEvent id="txCancelBoundary" attachedToRef="tx">
              <bpmn:cancelEventDefinition id="tcb"/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);

    // 1) 顶层异步补偿晚于主流程 EndEvent 完成 -> 必须触发 ProcessInstanceLifeCycle.COMPLETING
    final long topPi = createProcessInstance(DEF_ID, "procAsyncEdge", -1L);
    final ActivityInstanceRecord taskARec =
        createActivity(topPi, topPi, DEF_ID, "procAsyncEdge", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(taskARec, REQ_ID));
    deleteActivity(taskARec);

    assertTrue(compensationBehavior.triggerNextAsyncStep(topPi, null, Long.MAX_VALUE, null, REQ_ID) >= 0);
    final ActivityInstanceRecord compARec = persistLastActivating("compA");
    // 模拟主流程已无其他活跃子节点（compA 本身完成出表）
    deleteActivity(compARec);
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compARec, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(c -> c.key() == topPi && c.lifeCycle() == ProcessInstanceLifeCycle.COMPLETING));

    // 2) 事务内先触发异步补偿未完成时遇嵌套子流程里的 CancelEndEvent -> 进入 COMPLETING_AFTER，异步补偿完成后触发 CancelBoundaryEvent
    final long txPi = createProcessInstance(DEF_ID, "procAsyncEdge", -1L);
    final ActivityInstanceRecord txRec =
        createActivity(txPi, txPi, DEF_ID, "procAsyncEdge", "tx", BpmnElementType.TRANSACTION);
    final ActivityInstanceRecord bookRec =
        createActivity(
            txPi,
            txRec.getActivityInstanceId(),
            DEF_ID,
            "procAsyncEdge",
            "book",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(bookRec, REQ_ID));
    deleteActivity(bookRec);

    commands.clear();
    assertTrue(
        compensationBehavior.triggerNextAsyncStep(
                txRec.getActivityInstanceId(), null, Long.MAX_VALUE, null, REQ_ID)
            >= 0);
    final ActivityInstanceRecord inFlightAsync = persistLastActivating("cancelBook");

    // 嵌套子流程内的 CancelEndEvent 也能向上找到最近一层 TRANSACTION（Fix #6）
    final ActivityInstanceRecord txInner =
        createActivity(
            txPi,
            txRec.getActivityInstanceId(),
            DEF_ID,
            "procAsyncEdge",
            "txInner",
            BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord nestedCancelEnd =
        createActivity(
            txPi,
            txInner.getActivityInstanceId(),
            DEF_ID,
            "procAsyncEdge",
            "nestedCancelEnd",
            BpmnElementType.END_EVENT);
    commands.clear();
    final Either<String, Boolean> nestedCancelRes =
        throwEventDispatcher.dispatchEndThrow(
            process.getElementById("nestedCancelEnd", BpmnEndEvent.class),
            new ActivityContent(nestedCancelEnd, REQ_ID));
    assertTrue(nestedCancelRes.isRight() && Boolean.FALSE.equals(nestedCancelRes.get()));
    final ProcessInstanceBatchRecord cancelBatch =
        (ProcessInstanceBatchRecord)
            commands.stream()
                .filter(c -> c.value() instanceof ProcessInstanceBatchRecord)
                .findFirst()
                .orElseThrow()
                .value();
    assertTrue(
        BatchBehavior.isTransactionCancelBatch(cancelBatch, realRepo.instanceRepository()));
    assertEquals(txRec.getActivityInstanceId(), cancelBatch.getBatchBusinessId());

    // 事务进入 onCompletingAfter -> 落盘 UPDATING(COMPLETING_AFTER)，因 inFlightAsync 在途暂不触发边界
    when(behavior.activityInstanceBehavior()).thenReturn(mock(ActivityInstanceBehavior.class));
    when(behavior.inputOutputBehavior()).thenReturn(mock(InputOutputBehavior.class));
    final TransactionSubProcessElementProcessor txProc =
        new TransactionSubProcessElementProcessor(writer);
    events.clear();
    commands.clear();
    txProc.onCompletingAfter(
        process.getElementById("tx", BpmnContainer.class), new ActivityContent(txRec, REQ_ID));
    assertTrue(events.stream().anyMatch(e -> e.lifeCycle() == ActivityInstanceLifeCycle.UPDATING));
    realRepo.instanceRepository().update(txRec.getActivityInstanceId(), txRec);
    assertTrue(commands.isEmpty());

    // 在途异步补偿完成 -> 必须走 txCancelBoundary 而非正常 COMPLETING
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(inFlightAsync, REQ_ID)));
    assertEquals(
        "txCancelBoundary",
        ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());
  }

  @Test
  void compensationThrownInsideErrorEventSubProcessCompensatesOuterHostScope() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:error id="e1" name="e1" errorCode="ERR_1"/>
          <bpmn:process id="procEspComp" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:subProcess id="errEsp" triggeredByEvent="true">
              <bpmn:startEvent id="errStart">
                <bpmn:errorEventDefinition id="eed" errorRef="e1"/>
              </bpmn:startEvent>
              <bpmn:intermediateThrowEvent id="throwInEsp">
                <bpmn:compensateEventDefinition id="tcd" waitForCompletion="true"/>
              </bpmn:intermediateThrowEvent>
              <bpmn:endEvent id="errEnd"/>
            </bpmn:subProcess>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procEspComp", -1L);
    final ActivityInstanceRecord taskARec =
        createActivity(piId, piId, DEF_ID, "procEspComp", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(taskARec, REQ_ID));
    deleteActivity(taskARec);

    final ActivityInstanceRecord espRec =
        createActivity(
            piId, piId, DEF_ID, "procEspComp", "errEsp", BpmnElementType.EVENT_SUB_PROCESS);
    final ActivityInstanceRecord throwInEsp =
        createActivity(
            piId,
            espRec.getActivityInstanceId(),
            DEF_ID,
            "procEspComp",
            "throwInEsp",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    final BpmnIntermediateThrowEvent throwEl =
        process.getElementById("throwInEsp", BpmnIntermediateThrowEvent.class);

    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwInEsp, REQ_ID), throwEl.getCompensation(), null));
    final ActivityInstanceRecord compA = persistLastActivating("compA");

    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compA, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwInEsp.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));
  }

  @Test
  void nestedDefaultSubProcessSupportsDeletedParentAndTargetedActivityRef() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procNestedRef" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:subProcess id="subB">
              <bpmn:startEvent id="ss"/>
              <bpmn:serviceTask id="inner1"/>
              <bpmn:boundaryEvent id="bc1" attachedToRef="inner1">
                <bpmn:compensateEventDefinition id="cd1"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compInner1" isForCompensation="true"/>
              <bpmn:serviceTask id="inner2"/>
              <bpmn:boundaryEvent id="bc2" attachedToRef="inner2">
                <bpmn:compensateEventDefinition id="cd2"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compInner2" isForCompensation="true"/>
              <bpmn:endEvent id="se"/>
              <bpmn:association id="a2" associationDirection="One" sourceRef="bc1" targetRef="compInner1"/>
              <bpmn:association id="a3" associationDirection="One" sourceRef="bc2" targetRef="compInner2"/>
            </bpmn:subProcess>
            <bpmn:intermediateThrowEvent id="throwAll">
              <bpmn:compensateEventDefinition id="tcdAll" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateThrowEvent id="throwSubB">
              <bpmn:compensateEventDefinition id="tcdSubB" waitForCompletion="true" activityRef="subB"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);

    // 场景 A: 全作用域 LIFO（subB 已完成并从活跃表删除 -> 仍通过 HANDLER_INDEX 准确回溯至 compA）
    final long piAll = createProcessInstance(DEF_ID, "procNestedRef", -1L);
    final ActivityInstanceRecord a1 =
        createActivity(piAll, piAll, DEF_ID, "procNestedRef", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(a1, REQ_ID));
    deleteActivity(a1);

    final ActivityInstanceRecord subB1 =
        createActivity(piAll, piAll, DEF_ID, "procNestedRef", "subB", BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord i1 =
        createActivity(
            piAll,
            subB1.getActivityInstanceId(),
            DEF_ID,
            "procNestedRef",
            "inner1",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(i1, REQ_ID));
    final ActivityInstanceRecord i2 =
        createActivity(
            piAll,
            subB1.getActivityInstanceId(),
            DEF_ID,
            "procNestedRef",
            "inner2",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(i2, REQ_ID));
    compensationBehavior.registerIfCompensable(new ActivityContent(subB1, REQ_ID));
    // 真实引擎中已完成的子流程行会被 RocksdbRepositoryActivityInstanceCompletedApplierImpl 删除
    deleteActivity(subB1);

    final ActivityInstanceRecord throwAllRec =
        createActivity(
            piAll,
            piAll,
            DEF_ID,
            "procNestedRef",
            "throwAll",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwAllRec, REQ_ID),
            process.getElementById("throwAll", BpmnIntermediateThrowEvent.class).getCompensation(),
            null));
    final ActivityInstanceRecord c2 = persistLastActivating("compInner2");
    commands.clear();
    assertTrue(compensationBehavior.handleIfCompensationHandlerCompleted(new ActivityContent(c2, REQ_ID)));
    final ActivityInstanceRecord c1 = persistLastActivating("compInner1");
    commands.clear();
    assertTrue(compensationBehavior.handleIfCompensationHandlerCompleted(new ActivityContent(c1, REQ_ID)));
    final ActivityInstanceRecord ca = persistLastActivating("compA");
    commands.clear();
    assertTrue(compensationBehavior.handleIfCompensationHandlerCompleted(new ActivityContent(ca, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwAllRec.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));

    // 场景 B: activityRef="subB"（仅触发 compInner2 -> compInner1，不得泄漏过滤条件，也不得触发 compA）
    final long piRef = createProcessInstance(DEF_ID, "procNestedRef", -1L);
    final ActivityInstanceRecord a2 =
        createActivity(piRef, piRef, DEF_ID, "procNestedRef", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(a2, REQ_ID));
    deleteActivity(a2);

    final ActivityInstanceRecord subB2 =
        createActivity(piRef, piRef, DEF_ID, "procNestedRef", "subB", BpmnElementType.SUB_PROCESS);
    final ActivityInstanceRecord j1 =
        createActivity(
            piRef,
            subB2.getActivityInstanceId(),
            DEF_ID,
            "procNestedRef",
            "inner1",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(j1, REQ_ID));
    final ActivityInstanceRecord j2 =
        createActivity(
            piRef,
            subB2.getActivityInstanceId(),
            DEF_ID,
            "procNestedRef",
            "inner2",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(j2, REQ_ID));
    compensationBehavior.registerIfCompensable(new ActivityContent(subB2, REQ_ID));
    deleteActivity(subB2);

    final ActivityInstanceRecord throwRefRec =
        createActivity(
            piRef,
            piRef,
            DEF_ID,
            "procNestedRef",
            "throwSubB",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwRefRec, REQ_ID),
            process.getElementById("throwSubB", BpmnIntermediateThrowEvent.class).getCompensation(),
            null));
    final ActivityInstanceRecord rc2 = persistLastActivating("compInner2");
    commands.clear();
    assertTrue(compensationBehavior.handleIfCompensationHandlerCompleted(new ActivityContent(rc2, REQ_ID)));
    final ActivityInstanceRecord rc1 = persistLastActivating("compInner1");
    commands.clear();
    assertTrue(compensationBehavior.handleIfCompensationHandlerCompleted(new ActivityContent(rc1, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwRefRec.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .noneMatch(
                c ->
                    "compA"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));
  }

  // ==================== Verifier 终验复审回归测试（#36） ====================

  @Test
  void multiInstanceTaskAndSubProcessCompensateAllIterationsInLifo() {
    // 1) 多实例 Task（3 迭代）带补偿边界：同步触发 3 次，异步批也触发 3 次
    final String miTaskXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procMiTask" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="miTask">
              <bpmn:multiInstanceLoopCharacteristics>
                <bpmn:loopCardinality>3</bpmn:loopCardinality>
              </bpmn:multiInstanceLoopCharacteristics>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="bcMi" attachedToRef="miTask">
              <bpmn:compensateEventDefinition id="cdMi"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compMi" isForCompensation="true"/>
            <bpmn:intermediateThrowEvent id="throwSync">
              <bpmn:compensateEventDefinition id="tcdS" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateThrowEvent id="throwAsync">
              <bpmn:compensateEventDefinition id="tcdA" waitForCompletion="false"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcMi" targetRef="compMi"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess miTaskProc = parseProcess(DEF_ID, miTaskXml);

    // 同步 3 迭代 LIFO
    final long piSync = createProcessInstance(DEF_ID, "procMiTask", -1L);
    final ActivityInstanceRecord miBodySync =
        createActivity(
            piSync, piSync, DEF_ID, "procMiTask", "miTask", BpmnElementType.MULTI_INSTANCE_BODY);
    final List<Long> iterIds = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final ActivityInstanceRecord iter =
          createActivity(
              piSync,
              miBodySync.getActivityInstanceId(),
              DEF_ID,
              "procMiTask",
              "miTask",
              BpmnElementType.SERVICE_TASK);
      iterIds.add(iter.getActivityInstanceId());
      compensationBehavior.registerIfCompensable(new ActivityContent(iter, REQ_ID));
      deleteActivity(iter);
    }
    compensationBehavior.registerIfCompensable(new ActivityContent(miBodySync, REQ_ID));
    deleteActivity(miBodySync);

    final ActivityInstanceRecord throwSyncRec =
        createActivity(
            piSync,
            piSync,
            DEF_ID,
            "procMiTask",
            "throwSync",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwSyncRec, REQ_ID),
            miTaskProc
                .getElementById("throwSync", BpmnIntermediateThrowEvent.class)
                .getCompensation(),
            null));
    final List<Long> compensatedOrder = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final ActivityInstanceRecord handler = persistLastActivating("compMi");
      compensatedOrder.add(handler.getStartActivityInstanceId());
      commands.clear();
      assertTrue(
          compensationBehavior.handleIfCompensationHandlerCompleted(
              new ActivityContent(handler, REQ_ID)));
    }
    assertEquals(List.of(iterIds.get(2), iterIds.get(1), iterIds.get(0)), compensatedOrder);
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwSyncRec.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));

    // 异步 3 迭代（miBody 触发子异步批）
    final long piAsync = createProcessInstance(DEF_ID, "procMiTask", -1L);
    final ActivityInstanceRecord miBodyAsync =
        createActivity(
            piAsync, piAsync, DEF_ID, "procMiTask", "miTask", BpmnElementType.MULTI_INSTANCE_BODY);
    for (int i = 0; i < 3; i++) {
      final ActivityInstanceRecord iter =
          createActivity(
              piAsync,
              miBodyAsync.getActivityInstanceId(),
              DEF_ID,
              "procMiTask",
              "miTask",
              BpmnElementType.SERVICE_TASK);
      compensationBehavior.registerIfCompensable(new ActivityContent(iter, REQ_ID));
      deleteActivity(iter);
    }
    compensationBehavior.registerIfCompensable(new ActivityContent(miBodyAsync, REQ_ID));
    deleteActivity(miBodyAsync);

    commands.clear();
    assertTrue(
        compensationBehavior.triggerNextAsyncStep(piAsync, null, Long.MAX_VALUE, null, REQ_ID)
            >= 0);
    final ProcessInstanceBatchRecord childBatch =
        (ProcessInstanceBatchRecord)
            commands.stream()
                .filter(c -> c.lifeCycle() == ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC)
                .findFirst()
                .orElseThrow()
                .value();
    assertEquals(miBodyAsync.getActivityInstanceId(), childBatch.getBatchBusinessId());
    int asyncTriggered = 0;
    long cursor = Long.MAX_VALUE;
    for (int step = 0; step < 5; step++) {
      commands.clear();
      final long next =
          compensationBehavior.triggerNextAsyncStep(
              childBatch.getBatchBusinessId(), null, cursor, null, REQ_ID);
      if (next < 0) {
        break;
      }
      asyncTriggered++;
      cursor = next;
    }
    assertEquals(3, asyncTriggered);

    // 2) 多实例内嵌 SubProcess（内部含可补偿任务，无外挂边界）：排空全部已完成迭代
    final String miSubXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procMiSub" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:subProcess id="miSub">
              <bpmn:multiInstanceLoopCharacteristics>
                <bpmn:loopCardinality>2</bpmn:loopCardinality>
              </bpmn:multiInstanceLoopCharacteristics>
              <bpmn:startEvent id="ss"/>
              <bpmn:serviceTask id="innerTask"/>
              <bpmn:boundaryEvent id="bcInner" attachedToRef="innerTask">
                <bpmn:compensateEventDefinition id="cdInner"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compInner" isForCompensation="true"/>
              <bpmn:endEvent id="se"/>
              <bpmn:association id="a2" associationDirection="One" sourceRef="bcInner" targetRef="compInner"/>
            </bpmn:subProcess>
            <bpmn:intermediateThrowEvent id="throwAll">
              <bpmn:compensateEventDefinition id="tcdAll" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess miSubProc = parseProcess(DEF_ID + 1L, miSubXml);
    final long piSub = createProcessInstance(DEF_ID + 1L, "procMiSub", -1L);
    final ActivityInstanceRecord miSubBody =
        createActivity(
            piSub, piSub, DEF_ID + 1L, "procMiSub", "miSub", BpmnElementType.MULTI_INSTANCE_BODY);
    for (int i = 0; i < 2; i++) {
      final ActivityInstanceRecord subIter =
          createActivity(
              piSub,
              miSubBody.getActivityInstanceId(),
              DEF_ID + 1L,
              "procMiSub",
              "miSub",
              BpmnElementType.SUB_PROCESS);
      final ActivityInstanceRecord inner =
          createActivity(
              piSub,
              subIter.getActivityInstanceId(),
              DEF_ID + 1L,
              "procMiSub",
              "innerTask",
              BpmnElementType.SERVICE_TASK);
      compensationBehavior.registerIfCompensable(new ActivityContent(inner, REQ_ID));
      deleteActivity(inner);
      compensationBehavior.registerIfCompensable(new ActivityContent(subIter, REQ_ID));
      deleteActivity(subIter);
    }
    compensationBehavior.registerIfCompensable(new ActivityContent(miSubBody, REQ_ID));
    deleteActivity(miSubBody);

    final ActivityInstanceRecord throwAllSub =
        createActivity(
            piSub,
            piSub,
            DEF_ID + 1L,
            "procMiSub",
            "throwAll",
            BpmnElementType.INTERMEDIATE_THROW_EVENT);
    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(throwAllSub, REQ_ID),
            miSubProc
                .getElementById("throwAll", BpmnIntermediateThrowEvent.class)
                .getCompensation(),
            null));
    final ActivityInstanceRecord h2 = persistLastActivating("compInner");
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(h2, REQ_ID)));
    final ActivityInstanceRecord h1 = persistLastActivating("compInner");
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(h1, REQ_ID)));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.key() == throwAllSub.getActivityInstanceId()
                        && c.lifeCycle() == ActivityInstanceLifeCycle.COMPLETING));
  }

  @Test
  void callActivityChildProcessSchedulesCompensationCleanupOnTerminal() {
    when(behavior.historyCleanup())
        .thenReturn(
            mock(
                com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.HistoryCleanupBehavior
                    .class));
    when(behavior.incidentBehavior()).thenReturn(mock(IncidentBehavior.class));
    final var compProc =
        new com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor
            .BpmnProcessElementCompletedProcessor(writer);
    final var termProc =
        new com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor
            .BpmnProcessElementTerminatedProcessor(writer);
    final var cancelProc =
        new com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor
            .BpmnProcessElementCanceledProcessor(writer);

    for (final int mode : List.of(0, 1, 2)) {
      final long childPi = createProcessInstance(DEF_ID, "childProc", 7777L);
      final long sid = Protocol.encodeShardId(SHARD, idSeq.incrementAndGet());
      applyCompensationEvent(
          CompensationSubscriptionLifeCycle.CREATED,
          sid,
          new CompensationSubscriptionRecord()
              .setCompensationSubscriptionId(sid)
              .setProcessInstanceId(childPi)
              .setProcessDefinitionId(DEF_ID)
              .setProcessDefinitionKey("childProc")
              .setScopeActivityInstanceId(childPi)
              .setCompensableActivityInstanceId(sid + 10_000L)
              .setCompensableActivityDefinitionKey("t1")
              .setCompensationHandlerId("c1")
              .setHandlerType(CompensationHandlerType.BOUNDARY_HANDLER)
              .setCompletionSeq(0)
              .setWaitForCompletion(true)
              .setState(CompensationSubscriptionLifeCycle.CREATED));
      final ProcessInstanceRecord piRec = realRepo.processInstanceRepository().getRecord(childPi);
      final BusinessLogRecord<ProcessInstanceRecord> lr = mock(BusinessLogRecord.class);
      when(lr.getValue()).thenReturn(piRec);
      when(lr.getRequestId()).thenReturn(REQ_ID);
      when(lr.getKey()).thenReturn(childPi);
      when(lr.getBatchOperationReferenceKey()).thenReturn(-1L);
      commands.clear();
      if (mode == 0) {
        compProc.processRecord(lr);
      } else if (mode == 1) {
        termProc.processRecord(lr);
      } else {
        cancelProc.processRecord(lr);
      }
      assertTrue(
          commands.stream()
              .anyMatch(c -> c.lifeCycle() == ProcessInstanceBatchState.CLEANUP_COMPENSATION),
          "Child CallActivity process terminal mode " + mode + " must schedule CLEANUP_COMPENSATION");
    }
  }

  @Test
  void isTransactionCancelBatchDoesNotCollideWithMultiInstanceEarlyComplete() {
    final long piId = createProcessInstance(DEF_ID, "procBatch", -1L);
    final ActivityInstanceRecord miBody =
        createActivity(
            piId, piId, DEF_ID, "procBatch", "miTask", BpmnElementType.MULTI_INSTANCE_BODY);
    final ActivityInstanceRecord tx =
        createActivity(piId, piId, DEF_ID, "procBatch", "tx", BpmnElementType.TRANSACTION);

    final ProcessInstanceBatchRecord miBatch =
        new ProcessInstanceBatchRecord()
            .setBatchId(1L)
            .setRequestId(REQ_ID)
            .setBatchValueType(ValueType.ACTIVITY)
            .setBatchLifeCycle(ActivityInstanceLifeCycle.TERMINATING)
            .setBatchBusinessId(miBody.getActivityInstanceId())
            .setBatchType(
                com.anyilanxin.orcheng.protocol.business.record.command.processinstance
                    .BatchBusinessType.ACTIVITY_INSTANCE)
            .setBatchAfterValueType(ValueType.ACTIVITY)
            .setBatchAfterLifeCycle(ActivityInstanceLifeCycle.COMPLETING_AFTER)
            .setBatchAfterBusinessId(miBody.getActivityInstanceId())
            .setBatchAfterType(
                com.anyilanxin.orcheng.protocol.business.record.command.processinstance
                    .BatchBusinessType.ACTIVITY_INSTANCE);
    assertFalse(BatchBehavior.isTransactionCancelBatch(miBatch, realRepo.instanceRepository()));

    miBatch.setBatchBusinessId(tx.getActivityInstanceId());
    assertTrue(BatchBehavior.isTransactionCancelBatch(miBatch, realRepo.instanceRepository()));
  }

  @Test
  void multipleNonParallelEventSubProcessSupportsInterruptingAndNonInterruptingOr() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:signal id="sigA" name="SIG_A"/>
          <bpmn:signal id="sigB" name="SIG_B"/>
          <bpmn:process id="procMultiEsp" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:userTask id="t"/>
            <bpmn:endEvent id="e"/>
            <bpmn:subProcess id="espMultiNI" triggeredByEvent="true">
              <bpmn:startEvent id="startMultiNI" isInterrupting="false">
                <bpmn:signalEventDefinition id="sd1" signalRef="sigA"/>
                <bpmn:timerEventDefinition id="td1">
                  <bpmn:timeCycle>R3/PT10S</bpmn:timeCycle>
                </bpmn:timerEventDefinition>
              </bpmn:startEvent>
              <bpmn:endEvent id="e1"/>
            </bpmn:subProcess>
            <bpmn:subProcess id="espMultiI" triggeredByEvent="true">
              <bpmn:startEvent id="startMultiI" isInterrupting="true">
                <bpmn:signalEventDefinition id="sd2" signalRef="sigB"/>
                <bpmn:timerEventDefinition id="td2">
                  <bpmn:timeDuration>PT30S</bpmn:timeDuration>
                </bpmn:timerEventDefinition>
              </bpmn:startEvent>
              <bpmn:endEvent id="e2"/>
            </bpmn:subProcess>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procMultiEsp", -1L);
    final ActivityInstanceRecord procScope =
        createActivity(piId, piId, DEF_ID, "procMultiEsp", "procMultiEsp", BpmnElementType.PROCESS);
    events.clear();
    final Either<String, Boolean> subRes =
        catchEventBehavior.subscribeEventSubProcesses(
            process, new ActivityContent(procScope, REQ_ID));
    assertTrue(subRes.isRight() && Boolean.TRUE.equals(subRes.get()));

    final List<TimerEventRecord> createdTimers =
        events.stream()
            .filter(e -> e.lifeCycle() == TimerLifeCycle.CREATED)
            .map(e -> (TimerEventRecord) e.value())
            .toList();
    assertEquals(2, createdTimers.size());
    for (final TimerEventRecord tr : createdTimers) {
      realRepo.timerEventRepository().save(tr.getTimerId(), tr);
    }

    // 1) 触发非中断 Multiple ESP 的 cycle 定时器 -> 激活 espMultiNI 且重调度（多次触发能力）
    final TimerTriggerProcessor timerProcessor = new TimerTriggerProcessor(writer);
    final TimerEventRecord niTimer =
        createdTimers.stream()
            .filter(t -> "startMultiNI".equals(t.getActivityDefinitionKey()))
            .findFirst()
            .orElseThrow();
    events.clear();
    commands.clear();
    final BusinessLogRecord<TimerEventRecord> niLr = mock(BusinessLogRecord.class);
    when(niLr.getValue()).thenReturn(niTimer);
    when(niLr.getRequestId()).thenReturn(REQ_ID);
    timerProcessor.processRecord(niLr);
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .anyMatch(
                c ->
                    "espMultiNI"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));
    assertTrue(events.stream().anyMatch(e -> e.lifeCycle() == TimerLifeCycle.CREATED));

    // 2) 触发中断型 Multiple ESP 的 duration 定时器 -> 激活 espMultiI 且卸载兄弟定时器订阅，不重调度
    final TimerEventRecord intTimer =
        createdTimers.stream()
            .filter(t -> "startMultiI".equals(t.getActivityDefinitionKey()))
            .findFirst()
            .orElseThrow();
    events.clear();
    commands.clear();
    final BusinessLogRecord<TimerEventRecord> intLr = mock(BusinessLogRecord.class);
    when(intLr.getValue()).thenReturn(intTimer);
    when(intLr.getRequestId()).thenReturn(REQ_ID);
    timerProcessor.processRecord(intLr);
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .anyMatch(
                c ->
                    "espMultiI"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));
    assertTrue(events.stream().anyMatch(e -> e.lifeCycle() == TimerLifeCycle.CANCELED));
    assertTrue(events.stream().noneMatch(e -> e.lifeCycle() == TimerLifeCycle.CREATED));
  }

  @Test
  void transactionHazardSkipsCompensationAndNestedTransactionCancelsOnlyInner() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:error id="errHaz" name="haz" errorCode="HAZ"/>
          <bpmn:process id="procTxNested" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:transaction id="outerTx">
              <bpmn:startEvent id="os"/>
              <bpmn:serviceTask id="outerBook"/>
              <bpmn:boundaryEvent id="bcOuter" attachedToRef="outerBook">
                <bpmn:compensateEventDefinition id="cdOuter"/>
              </bpmn:boundaryEvent>
              <bpmn:serviceTask id="compOuter" isForCompensation="true"/>
              <bpmn:transaction id="innerTx">
                <bpmn:startEvent id="is"/>
                <bpmn:serviceTask id="innerBook"/>
                <bpmn:boundaryEvent id="bcInner" attachedToRef="innerBook">
                  <bpmn:compensateEventDefinition id="cdInner"/>
                </bpmn:boundaryEvent>
                <bpmn:serviceTask id="compInner" isForCompensation="true"/>
                <bpmn:endEvent id="innerCancelEnd">
                  <bpmn:cancelEventDefinition id="iced"/>
                </bpmn:endEvent>
                <bpmn:association id="a2" associationDirection="One" sourceRef="bcInner" targetRef="compInner"/>
              </bpmn:transaction>
              <bpmn:boundaryEvent id="innerCancelBoundary" attachedToRef="innerTx">
                <bpmn:cancelEventDefinition id="icb"/>
              </bpmn:boundaryEvent>
              <bpmn:association id="a1" associationDirection="One" sourceRef="bcOuter" targetRef="compOuter"/>
            </bpmn:transaction>
            <bpmn:boundaryEvent id="outerErrBoundary" attachedToRef="outerTx">
              <bpmn:errorEventDefinition id="oed" errorRef="errHaz"/>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);
    final long piId = createProcessInstance(DEF_ID, "procTxNested", -1L);
    final ActivityInstanceRecord outerTx =
        createActivity(piId, piId, DEF_ID, "procTxNested", "outerTx", BpmnElementType.TRANSACTION);
    final ActivityInstanceRecord outerBook =
        createActivity(
            piId,
            outerTx.getActivityInstanceId(),
            DEF_ID,
            "procTxNested",
            "outerBook",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(outerBook, REQ_ID));
    deleteActivity(outerBook);

    final ActivityInstanceRecord innerTx =
        createActivity(
            piId,
            outerTx.getActivityInstanceId(),
            DEF_ID,
            "procTxNested",
            "innerTx",
            BpmnElementType.TRANSACTION);
    final ActivityInstanceRecord innerBook =
        createActivity(
            piId,
            innerTx.getActivityInstanceId(),
            DEF_ID,
            "procTxNested",
            "innerBook",
            BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(innerBook, REQ_ID));
    deleteActivity(innerBook);

    // 1) 嵌套 Transaction 内层 CancelEndEvent -> 仅回滚 innerTx 并触发 innerCancelBoundary，绝不触发 compOuter
    final ActivityInstanceRecord innerCancelEnd =
        createActivity(
            piId,
            innerTx.getActivityInstanceId(),
            DEF_ID,
            "procTxNested",
            "innerCancelEnd",
            BpmnElementType.END_EVENT);
    commands.clear();
    final Either<String, Boolean> cancelRes =
        throwEventDispatcher.dispatchEndThrow(
            process.getElementById("innerCancelEnd", BpmnEndEvent.class),
            new ActivityContent(innerCancelEnd, REQ_ID));
    assertTrue(cancelRes.isRight() && Boolean.FALSE.equals(cancelRes.get()));
    final ProcessInstanceBatchRecord innerBatch =
        (ProcessInstanceBatchRecord)
            commands.stream()
                .filter(c -> c.value() instanceof ProcessInstanceBatchRecord)
                .findFirst()
                .orElseThrow()
                .value();
    assertEquals(innerTx.getActivityInstanceId(), innerBatch.getBatchBusinessId());

    commands.clear();
    compensationBehavior.startTransactionCancelCompensation(new ActivityContent(innerTx, REQ_ID));
    final ActivityInstanceRecord compInnerRec = persistLastActivating("compInner");
    commands.clear();
    assertTrue(
        compensationBehavior.handleIfCompensationHandlerCompleted(
            new ActivityContent(compInnerRec, REQ_ID)));
    assertEquals(
        "innerCancelBoundary",
        ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .noneMatch(
                c ->
                    "compOuter"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));

    // 2) Hazard（Error 边界）直退 outerTx，不得自动触发 compOuter 补偿
    commands.clear();
    final PropagationOutcome hazOutcome =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            new ActivityContent(outerTx, REQ_ID),
            "HAZ",
            "fatal hazard",
            null,
            true);
    assertEquals(PropagationOutcome.CAUGHT_INTERRUPTING, hazOutcome);
    assertEquals(
        "outerErrBoundary",
        ((ActivityInstanceRecord) commands.getLast().value()).getActivityDefinitionKey());
    assertTrue(
        commands.stream()
            .filter(c -> c.value() instanceof ActivityInstanceRecord)
            .noneMatch(
                c ->
                    "compOuter"
                        .equals(((ActivityInstanceRecord) c.value()).getActivityDefinitionKey())));
  }

  @Test
  void compensationWaitForCompletionDefaultsToTrueWhenAttributeOmitted() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="procWaitDefault" isExecutable="true">
            <bpmn:startEvent id="s"/>
            <bpmn:serviceTask id="taskA"/>
            <bpmn:boundaryEvent id="bcA" attachedToRef="taskA">
              <bpmn:compensateEventDefinition id="cdA"/>
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="compA" isForCompensation="true"/>
            <bpmn:intermediateThrowEvent id="throwOmitted">
              <bpmn:compensateEventDefinition id="tcdOmitted"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateThrowEvent id="throwTrue">
              <bpmn:compensateEventDefinition id="tcdTrue" waitForCompletion="true"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateThrowEvent id="throwFalse">
              <bpmn:compensateEventDefinition id="tcdFalse" waitForCompletion="false"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="endOmitted">
              <bpmn:compensateEventDefinition id="ecdOmitted"/>
            </bpmn:endEvent>
            <bpmn:endEvent id="endTrue">
              <bpmn:compensateEventDefinition id="ecdTrue" waitForCompletion="true"/>
            </bpmn:endEvent>
            <bpmn:endEvent id="endFalse">
              <bpmn:compensateEventDefinition id="ecdFalse" waitForCompletion="false"/>
            </bpmn:endEvent>
            <bpmn:association id="a1" associationDirection="One" sourceRef="bcA" targetRef="compA"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnProcess process = parseProcess(DEF_ID, xml);

    assertTrue(
        process
            .getElementById("throwOmitted", BpmnIntermediateThrowEvent.class)
            .getCompensation()
            .isWaitForCompletion());
    assertTrue(
        process
            .getElementById("throwTrue", BpmnIntermediateThrowEvent.class)
            .getCompensation()
            .isWaitForCompletion());
    assertFalse(
        process
            .getElementById("throwFalse", BpmnIntermediateThrowEvent.class)
            .getCompensation()
            .isWaitForCompletion());

    assertTrue(
        process
            .getElementById("endOmitted", BpmnEndEvent.class)
            .getCompensation()
            .isWaitForCompletion());
    assertTrue(
        process
            .getElementById("endTrue", BpmnEndEvent.class)
            .getCompensation()
            .isWaitForCompletion());
    assertFalse(
        process
            .getElementById("endFalse", BpmnEndEvent.class)
            .getCompensation()
            .isWaitForCompletion());

    // 运行期验证：省略属性 EndEvent 必须同步等待（返回 true），waitForCompletion="false" 必须异步派批（返回 false）
    final long piId = createProcessInstance(DEF_ID, "procWaitDefault", -1L);
    final ActivityInstanceRecord taskA =
        createActivity(
            piId, piId, DEF_ID, "procWaitDefault", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(taskA, REQ_ID));
    deleteActivity(taskA);

    final ActivityInstanceRecord endOmittedRec =
        createActivity(
            piId, piId, DEF_ID, "procWaitDefault", "endOmitted", BpmnElementType.END_EVENT);
    commands.clear();
    assertTrue(
        compensationBehavior.triggerCompensation(
            new ActivityContent(endOmittedRec, REQ_ID),
            process.getElementById("endOmitted", BpmnEndEvent.class).getCompensation(),
            null));
    assertTrue(
        commands.stream()
            .anyMatch(
                c ->
                    c.value() instanceof ActivityInstanceRecord ar
                        && "compA".equals(ar.getActivityDefinitionKey())));

    final long piAsync = createProcessInstance(DEF_ID, "procWaitDefault", -1L);
    final ActivityInstanceRecord taskA2 =
        createActivity(
            piAsync, piAsync, DEF_ID, "procWaitDefault", "taskA", BpmnElementType.SERVICE_TASK);
    compensationBehavior.registerIfCompensable(new ActivityContent(taskA2, REQ_ID));
    deleteActivity(taskA2);

    final ActivityInstanceRecord endFalseRec =
        createActivity(
            piAsync, piAsync, DEF_ID, "procWaitDefault", "endFalse", BpmnElementType.END_EVENT);
    commands.clear();
    assertFalse(
        compensationBehavior.triggerCompensation(
            new ActivityContent(endFalseRec, REQ_ID),
            process.getElementById("endFalse", BpmnEndEvent.class).getCompensation(),
            null));
    assertTrue(
        commands.stream()
            .anyMatch(c -> c.lifeCycle() == ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC));
  }

  // ==================== Helpers ====================

  private BpmnProcess parseProcess(final long defId, final String xml) {
    final BpmnModelInstance model =
        Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    final BpmnProcess process =
        new BpmnTransformer(scriptEngine).transformDefinitions(model).getFirst();
    processes.put(defId, process);
    return process;
  }

  private long createProcessInstance(
      final long defId, final String defKey, final long refActivityInstanceId) {
    final long piId = Protocol.encodeShardId(SHARD, idSeq.incrementAndGet());
    final ProcessInstanceRecord proc =
        new ProcessInstanceRecord()
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(defKey)
            .setReferenceActivityInstanceId(refActivityInstanceId)
            .setTenantId("t1");
    realRepo.processInstanceRepository().save(piId, proc);
    return piId;
  }

  private ActivityInstanceRecord createActivity(
      final long piId,
      final long parentId,
      final long defId,
      final String defKey,
      final String actKey,
      final BpmnElementType type) {
    final long actId = Protocol.encodeShardId(SHARD, idSeq.incrementAndGet());
    final ActivityInstanceRecord rec =
        new ActivityInstanceRecord()
            .setActivityInstanceId(actId)
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setParentActivityInstanceId(parentId)
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(defKey)
            .setActivityDefinitionKey(actKey)
            .setActivityDefinitionType(type)
            .setState(ActivityInstanceState.ACTIVE)
            .setTenantId("t1");
    realRepo.instanceRepository().save(actId, rec);
    return rec;
  }

  private void deleteActivity(final ActivityInstanceRecord rec) {
    realRepo
        .instanceRepository()
        .delete(
            rec.getProcessInstanceId(),
            rec.getParentActivityInstanceId(),
            rec.getActivityInstanceId());
  }

  private ActivityInstanceRecord persistLastActivating(final String expectedKey) {
    final ActivityInstanceRecord rec =
        commands.stream()
            .filter(
                c ->
                    c.lifeCycle() == ActivityInstanceLifeCycle.ACTIVATING
                        && c.value() instanceof ActivityInstanceRecord)
            .map(c -> (ActivityInstanceRecord) c.value())
            .filter(r -> expectedKey.equals(r.getActivityDefinitionKey()))
            .findFirst()
            .orElseThrow(
                () ->
                    new AssertionError(
                        "Expected ACTIVATING for "
                            + expectedKey
                            + ", actual commands="
                            + commands.stream()
                                .map(
                                    c ->
                                        c.lifeCycle()
                                            + ":"
                                            + (c.value() instanceof ActivityInstanceRecord ar
                                                ? ar.getActivityDefinitionKey()
                                                : c.value().getClass().getSimpleName()))
                                .toList()));
    realRepo.instanceRepository().save(rec.getActivityInstanceId(), rec);
    return rec;
  }

  private void applyCompensationEvent(
      final CompensationSubscriptionLifeCycle lc,
      final long key,
      final CompensationSubscriptionRecord rec) {
    switch (lc) {
      case CREATED -> new RocksdbRepositoryCompensationCreatedApplierImpl(realRepo).applyState(key, rec);
      case TRIGGERED -> new RocksdbRepositoryCompensationTriggeredApplierImpl(realRepo).applyState(key, rec);
      case COMPLETED -> new RocksdbRepositoryCompensationCompletedApplierImpl(realRepo).applyState(key, rec);
      case CANCELED -> new RocksdbRepositoryCompensationCanceledApplierImpl(realRepo).applyState(key, rec);
    }
  }

  private static UnifiedRecordValue cloneIfPossible(final UnifiedRecordValue val) {
    if (val instanceof final CompensationSubscriptionRecord r) {
      final CompensationSubscriptionRecord copy = new CompensationSubscriptionRecord();
      copy.cloneFrom(r);
      return copy;
    }
    if (val instanceof final ActivityInstanceRecord r) {
      final ActivityInstanceRecord copy = new ActivityInstanceRecord();
      copyRoundTrip(r, copy);
      return copy;
    }
    if (val instanceof final ProcessInstanceBatchRecord r) {
      final ProcessInstanceBatchRecord copy = new ProcessInstanceBatchRecord();
      copyRoundTrip(r, copy);
      return copy;
    }
    if (val instanceof final TimerEventRecord r) {
      final TimerEventRecord copy = new TimerEventRecord();
      copyRoundTrip(r, copy);
      return copy;
    }
    return val;
  }

  private static <T extends com.anyilanxin.orcheng.structpack.UnpackedObject> void copyRoundTrip(
      final T src, final T dst) {
    final byte[] bytes = new byte[src.getLength()];
    final org.agrona.concurrent.UnsafeBuffer buf = new org.agrona.concurrent.UnsafeBuffer(bytes);
    src.write(buf, 0);
    dst.wrap(buf, 0, bytes.length);
  }
}
