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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEventBasedGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.AuthorizationCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.eventsubprocess.EventSubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess.SubProcessElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.gateway.EventBasedGatewayElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.process.processor.BpmnProcessElementActivatedProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor.ConditionalEvaluateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor.ConditionalStartEvaluateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.conditional.processor.ConditionalStartEvaluateApiProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalStartEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalStartEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;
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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/**
 * Phase 2 真实 RocksDB 测试：条件开始事件生命周期与 API/评估/游标续批/鉴权/闸门、EventBasedGateway 条件分支、流程级与嵌套子流程级
 * EventSubProcess 条件开始事件。
 */
class ConditionalEventsPhase2Test {
  private static final long REQ_ID = 900L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private BusinessRepository repoSpy;
  private MutableBpmnResourceRepository bpmnRepo;
  private LogEventWriter writer;
  private TimerDueDateChecker timerChecker;
  private VariableBehavior varBehavior;
  private IncidentBehavior incidentBehavior;
  private ActivityInstanceBehavior actBehavior;
  private CatchEventBehavior catchBehavior;
  private ProcessDefinitionBehavior defBehavior;
  private ScriptEngine scriptEngine;
  private AtomicLong globalSeq;
  private AtomicLong shardSeq;
  private AtomicBoolean gateOpen;
  private Map<Long, Map<String, Object>> scopeVars;
  private List<ActivityInstanceRecord> activatingActivities;
  private List<Long> completingActivities;
  private List<ProcessInstanceRecord> startedProcesses;
  private List<ConditionalStartEvaluateRecord> startEvalCmds;
  private List<Long> startEvalCursors;
  private List<ConditionalEvaluateResponseRecord> apiResponses;
  private List<String> apiErrors;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cond-p2").toString(),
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
    gateOpen = new AtomicBoolean(true);
    scopeVars = new HashMap<>();
    activatingActivities = new ArrayList<>();
    completingActivities = new ArrayList<>();
    startedProcesses = new ArrayList<>();
    startEvalCmds = new ArrayList<>();
    startEvalCursors = new ArrayList<>();
    apiResponses = new ArrayList<>();
    apiErrors = new ArrayList<>();

    writer = mock(LogEventWriter.class);
    timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenAnswer(_ -> gateOpen.get());
    final Behavior behavior = mock(Behavior.class);
    varBehavior = mock(VariableBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);
    actBehavior = mock(ActivityInstanceBehavior.class);
    final InputOutputBehavior ioBehavior = mock(InputOutputBehavior.class);
    when(ioBehavior.createActivityInput(any(), any())).thenReturn(Either.right(true));

    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.nextGlobalKey())
        .thenAnswer(_ -> Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, globalSeq.incrementAndGet()));
    when(writer.nextShardKey()).thenAnswer(_ -> Protocol.encodeShardId(2, shardSeq.incrementAndGet()));
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(2, shardSeq.incrementAndGet()));
    when(writer.currentAuthorizationMetadata()).thenReturn("");

    when(behavior.variableBehavior()).thenReturn(varBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(actBehavior);
    when(behavior.batchBehavior()).thenReturn(mock(BatchBehavior.class));
    when(behavior.inputOutputBehavior()).thenReturn(ioBehavior);
    when(behavior.sequenceFlowBehavior()).thenReturn(mock(SequenceFlowBehavior.class));
    when(behavior.jobBehavior()).thenReturn(mock(JobBehavior.class));

    when(varBehavior.scriptContext(any(ActivityContent.class)))
        .thenAnswer(
            inv -> {
              final ActivityContent ctx = inv.getArgument(0);
              final Map<String, Object> merged = new HashMap<>();
              merged.putAll(scopeVars.getOrDefault(ctx.getProcessInstanceId(), Map.of()));
              merged.putAll(scopeVars.getOrDefault(ctx.getActivityInstanceId(), Map.of()));
              return (ScriptContext) () -> merged;
            });

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (payload instanceof final ConditionalSubscriptionRecord rec) {
                realRepo.getAppliers().applyState(key, lc.getValueType(), lc, rec);
              } else if (payload instanceof final SignalSubscriptionRecord rec) {
                realRepo.getAppliers().applyState(key, lc.getValueType(), lc, rec);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == ActivityInstanceLifeCycle.ACTIVATING
                  && payload instanceof final ActivityInstanceRecord rec) {
                activatingActivities.add(rec);
              } else if (lc == ActivityInstanceLifeCycle.COMPLETING) {
                completingActivities.add(key);
              } else if (lc == ProcessInstanceLifeCycle.ACTIVATING
                  && payload instanceof final ProcessInstanceRecord pi) {
                startedProcesses.add(pi);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final ValueLifeCycle lc = inv.getArgument(1);
              final long cursor = inv.getArgument(4);
              final Object payload = inv.getArgument(5);
              if (lc == ConditionalStartEvaluateLifeCycle.EVALUATE
                  && payload instanceof final ConditionalStartEvaluateRecord rec) {
                final ConditionalStartEvaluateRecord copy = new ConditionalStartEvaluateRecord();
                copy.setConditionalEvaluationId(rec.getConditionalEvaluationId())
                    .setTenantId(rec.getTenantIdBuffer())
                    .setProcessDefinitionKey(rec.getProcessDefinitionKeyBuffer())
                    .setVariables(rec.getVariablesBuffer());
                startEvalCmds.add(copy);
                startEvalCursors.add(cursor);
              }
              return null;
            })
        .when(writer)
        .addCommand(
            anyLong(), any(ValueLifeCycle.class), anyLong(), anyLong(), anyLong(), any());

    doAnswer(
            inv -> {
              final ConditionalEvaluateResponseRecord resp = inv.getArgument(2);
              final ConditionalEvaluateResponseRecord copy =
                  new ConditionalEvaluateResponseRecord()
                      .setConditionalEvaluationId(resp.getConditionalEvaluationId())
                      .setTenantId(resp.getTenantIdBuffer())
                      .setProcessDefinitionKey(resp.getProcessDefinitionKeyBuffer());
              apiResponses.add(copy);
              return null;
            })
        .when(writer)
        .adResponse(any(), anyLong(), any());

    doAnswer(
            inv -> {
              apiErrors.add(inv.getArgument(2));
              return null;
            })
        .when(writer)
        .adErrorResponse(anyLong(), anyInt(), any());

    catchBehavior =
        new CatchEventBehavior(writer, varBehavior, timerChecker, mock(JobBehavior.class));
    when(behavior.catchEvent()).thenReturn(catchBehavior);
    defBehavior = new ProcessDefinitionBehavior(writer, catchBehavior);
    when(behavior.processDefinitionBehavior()).thenReturn(defBehavior);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void startEventLifecycleUpgradeSuspendActivateDeleteAndEvaluate() {
    final BpmnProcess procA = new BpmnProcess("procA");
    final BpmnStartEvent sA = startCondEvent("startA", "=amount > 100");
    procA.addStartEvent(sA);
    procA.addFlowElement(sA);

    final BpmnProcess procB = new BpmnProcess("procB");
    final BpmnStartEvent sB = startCondEvent("startB", "=vip == true");
    procB.addStartEvent(sB);
    procB.addFlowElement(sB);

    final BpmnProcess procBad = new BpmnProcess("procBad");
    final BpmnStartEvent sBad = startCondEvent("startBad", "=123");
    procBad.addStartEvent(sBad);
    procBad.addFlowElement(sBad);

    final ProcessDefinitionRecord defA1 = defRecord(101L, "procA", "t1", false);
    final ProcessDefinitionRecord defA2 = defRecord(102L, "procA", "t1", false);
    final ProcessDefinitionRecord defB1 = defRecord(201L, "procB", "t1", false);
    final ProcessDefinitionRecord defB_t2 = defRecord(202L, "procB", "t2", false);
    final ProcessDefinitionRecord defBad = defRecord(301L, "procBad", "t1", false);

    when(bpmnRepo.getRuntime(101L)).thenReturn(new ProcessDefinitionRuntime(procA, null));
    when(bpmnRepo.getRuntime(102L)).thenReturn(new ProcessDefinitionRuntime(procA, null));
    when(bpmnRepo.getRuntime(201L)).thenReturn(new ProcessDefinitionRuntime(procB, null));
    when(bpmnRepo.getRuntime(202L)).thenReturn(new ProcessDefinitionRuntime(procB, null));
    when(bpmnRepo.getRuntime(301L)).thenReturn(new ProcessDefinitionRuntime(procBad, null));
    when(bpmnRepo.get("procA", "t1")).thenReturn(defA1);
    when(bpmnRepo.get("procB", "t1")).thenReturn(defB1);
    when(bpmnRepo.get("procB", "t2")).thenReturn(defB_t2);
    when(bpmnRepo.get("procBad", "t1")).thenReturn(defBad);

    // 1. 部署登记 & starterEvents() 回填
    defBehavior.registerStartEvent(defA1, procA.getStartEvents());
    assertEquals(1, defA1.starterEvents().size());
    assertEquals(StartEventType.CONDITIONAL, defA1.starterEvents().iterator().next().getType());
    defBehavior.registerStartEvent(defB1, procB.getStartEvents());
    defBehavior.registerStartEvent(defB_t2, procB.getStartEvents());
    defBehavior.registerStartEvent(defBad, procBad.getStartEvents());

    // 2. 版本升级：取消旧版本后注册 v2；挂起 v1(onlyTargetDefinition=true) 不误伤活跃 v2
    defBehavior.cancelRegisterStartEvent(false, defA2, false);
    defBehavior.registerStartEvent(defA2, procA.getStartEvents());
    when(bpmnRepo.get("procA", "t1")).thenReturn(defA2);
    defBehavior.cancelRegisterStartEvent(false, defA1, true);
    assertEquals(1, countStartSubs("t1", "procA"));

    // 3. 挂起 v2 再激活恢复
    defA2.setSuspension(true);
    defBehavior.cancelRegisterStartEvent(false, defA2, true);
    assertEquals(0, countStartSubs("t1", "procA"));
    defA2.setSuspension(false);
    defBehavior.restoreStartEventsIfLatest(false, defA2);
    assertEquals(1, countStartSubs("t1", "procA"));

    // 4. API 入口：保留前缀变量拒绝、关闸拒绝、正常异步回执
    final ConditionalStartEvaluateApiProcessor apiProc =
        new ConditionalStartEvaluateApiProcessor(writer);
    apiProc.processRecord(
        apiLogRecord(
            new ConditionalEvaluateRequestRecord()
                .setTenantId("t1")
                .setVariables(Map.of(VariableBehavior.ENGINE_RESERVED_PREFIX + "x", 1))));
    assertEquals(1, apiErrors.size());
    assertTrue(apiResponses.isEmpty());

    apiErrors.clear();
    gateOpen.set(false);
    apiProc.processRecord(
        apiLogRecord(
            new ConditionalEvaluateRequestRecord()
                .setTenantId("t1")
                .setVariables(Map.of("amount", 200))));
    assertEquals(1, apiErrors.size());
    assertTrue(apiResponses.isEmpty());

    apiErrors.clear();
    gateOpen.set(true);
    apiProc.processRecord(
        apiLogRecord(
            new ConditionalEvaluateRequestRecord()
                .setTenantId("t1")
                .setVariables(Map.of("amount", 200, "vip", true))));
    assertEquals(1, apiResponses.size());
    assertEquals("t1", apiResponses.getFirst().getTenantId());
    assertEquals(1, startEvalCmds.size());

    // 5. 后台评估：t1 下 procA + procB 命中，procBad 非布尔错误被隔离不拖垮前两者，t2 租户隔离不受影响
    final ConditionalStartEvaluateProcessor evalProc =
        new ConditionalStartEvaluateProcessor(writer);
    evalProc.processRecord(startEvalLogRecord(startEvalCmds.getFirst(), 0L));
    assertEquals(2, startedProcesses.size());
    assertTrue(
        startedProcesses.stream().allMatch(p -> "t1".equals(p.getTenantId())));
    assertTrue(
        startedProcesses.stream()
            .map(ProcessInstanceRecord::getProcessDefinitionKey)
            .toList()
            .containsAll(List.of("procA", "procB")));

    // 6. D3 缺失变量容忍 -> 不触发 procA，也不报错
    startedProcesses.clear();
    evalProc.processRecord(
        startEvalLogRecord(
            new ConditionalStartEvaluateRecord()
                .setConditionalEvaluationId(11L)
                .setTenantId("t1")
                .setProcessDefinitionKey("procA")
                .setVariables(Map.of()),
            0L));
    assertTrue(startedProcesses.isEmpty());

    // 7. 删除定义清理订阅
    defBehavior.cancelRegisterStartEvent(false, defA2, true);
    assertEquals(0, countStartSubs("t1", "procA"));
  }

  @Test
  void apiRejectsUnauthenticatedWhenAuthorizationEnabled() {
    final DefaultListableBeanFactory bf = new DefaultListableBeanFactory();
    final BrokerCfg brokerCfg = new BrokerCfg();
    final AuthorizationCfg authCfg = new AuthorizationCfg();
    authCfg.setEnabled(true);
    brokerCfg.setAuthorization(authCfg);
    bf.registerSingleton("brokerCfg", brokerCfg);
    when(writer.getBeanFactory()).thenReturn(bf);

    final ConditionalStartEvaluateApiProcessor apiProc =
        new ConditionalStartEvaluateApiProcessor(writer);
    apiProc.processRecord(
        apiLogRecord(
            new ConditionalEvaluateRequestRecord()
                .setTenantId("t1")
                .setVariables(Map.of("amount", 200))));
    assertEquals(1, apiErrors.size());
    assertTrue(apiResponses.isEmpty());
  }

  @Test
  void startEvaluateBatchesAcrossCursorBeyondInlineLimit() {
    final BpmnProcess proc = new BpmnProcess("batchDef");
    final BpmnStartEvent s = startCondEvent("startBatch", "=go == true");
    proc.addStartEvent(s);
    proc.addFlowElement(s);

    final int inlineLimit = 100;
    final int total = inlineLimit + 5;
    for (int i = 0; i < total; i++) {
      final long defId = 1000L + i;
      final String defKey = "batch-" + i;
      final ProcessDefinitionRecord def = defRecord(defId, defKey, "tBatch", false);
      when(bpmnRepo.getRuntime(defId)).thenReturn(new ProcessDefinitionRuntime(proc, null));
      when(bpmnRepo.get(defKey, "tBatch")).thenReturn(def);
      defBehavior.registerStartEvent(def, proc.getStartEvents());
    }

    final ConditionalStartEvaluateProcessor evalProc =
        new ConditionalStartEvaluateProcessor(writer);
    final ConditionalStartEvaluateRecord initial =
        new ConditionalStartEvaluateRecord()
            .setConditionalEvaluationId(500L)
            .setTenantId("tBatch")
            .setVariables(Map.of("go", true));
    evalProc.processRecord(startEvalLogRecord(initial, 0L));
    assertEquals(inlineLimit, startedProcesses.size());
    assertEquals(1, startEvalCmds.size());
    assertTrue(startEvalCursors.getFirst() > 0);

    // 续批推进剩余 5 条
    evalProc.processRecord(startEvalLogRecord(startEvalCmds.getFirst(), startEvalCursors.getFirst()));
    assertEquals(total, startedProcesses.size());
    assertEquals(1, startEvalCmds.size());
  }

  @Test
  void eventBasedGatewayConditionalImmediateWinAndAsyncWinMutualExclusion() {
    final BpmnProcess process = new BpmnProcess("ebg-proc");
    final BpmnEventBasedGateway gw = new BpmnEventBasedGateway("ebg");
    gw.setElementType(BpmnElementType.EVENT_BASED_GATEWAY);

    final BpmnCatchEventElement sigCatch = new BpmnCatchEventElement("icSig");
    sigCatch.setElementType(BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    final BpmnSignal sig = new BpmnSignal("sig-1");
    sig.setSignalName("goSig");
    sigCatch.setSignal(sig);

    final BpmnCatchEventElement condCatch1 = new BpmnCatchEventElement("icCond1");
    condCatch1.setElementType(BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    condCatch1.setCondition(scriptEngine.parse("=ready == true"));

    final BpmnCatchEventElement condCatch2 = new BpmnCatchEventElement("icCond2");
    condCatch2.setElementType(BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    condCatch2.setCondition(scriptEngine.parse("=ready == true"));

    gw.setEvents(List.of(sigCatch, condCatch1, condCatch2));
    process.addFlowElement(gw);
    process.addFlowElement(sigCatch);
    process.addFlowElement(condCatch1);
    process.addFlowElement(condCatch2);
    when(bpmnRepo.getRuntime(50L)).thenReturn(new ProcessDefinitionRuntime(process, null));

    // 1. 激活期条件即刻 true：首个满足者 condCatch1 胜出，已建兄弟 sigCatch 订阅被清理，condCatch2 不再订阅
    final long pi1 = Protocol.encodeShardId(2, 501L);
    final long gw1 = Protocol.encodeShardId(2, 502L);
    seedActivity(pi1, gw1, pi1, "ebg", BpmnElementType.EVENT_BASED_GATEWAY, 50L);
    scopeVars.put(pi1, Map.of("ready", true));
    final EventBasedGatewayElementProcessor ebgProc =
        new EventBasedGatewayElementProcessor(writer);
    ebgProc.onActivated(gw, new ActivityContent(realRepo.instanceRepository().getRecord(gw1), REQ_ID));
    assertEquals(1, activatingActivities.size());
    assertEquals("icCond1", activatingActivities.getFirst().getActivityDefinitionKey());
    assertEquals(List.of(gw1), completingActivities);
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi1));

    // 验证信号订阅已被撤销
    final List<Long> remainingSigs = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            gw1,
            s -> {
              remainingSigs.add(s.getSignalSubscriptionId());
              return true;
            });
    assertTrue(remainingSigs.isEmpty());

    // 2. 激活期条件 false -> 建立信号+双条件订阅；变量转 true 后首个胜出互斥取消所有兄弟
    activatingActivities.clear();
    completingActivities.clear();
    final long pi2 = Protocol.encodeShardId(2, 511L);
    final long gw2 = Protocol.encodeShardId(2, 512L);
    seedActivity(pi2, gw2, pi2, "ebg", BpmnElementType.EVENT_BASED_GATEWAY, 50L);
    scopeVars.put(pi2, Map.of("ready", false));
    ebgProc.onActivated(gw, new ActivityContent(realRepo.instanceRepository().getRecord(gw2), REQ_ID));
    assertTrue(activatingActivities.isEmpty());
    assertTrue(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi2));

    scopeVars.put(pi2, Map.of("ready", true));
    evaluate(pi2, pi2, List.of("ready"));
    assertEquals(1, activatingActivities.size());
    assertEquals(List.of(gw2), completingActivities);
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi2));
    remainingSigs.clear();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            gw2,
            s -> {
              remainingSigs.add(s.getSignalSubscriptionId());
              return true;
            });
    assertTrue(remainingSigs.isEmpty());
  }

  @Test
  void eventSubProcessInterruptingAndNonInterruptingProcessAndNestedScopes() {
    final BpmnProcess process = new BpmnProcess("esp-proc");

    // 流程级：中断条件 ESP + 非中断条件 ESP + 信号 ESP
    final BpmnContainer procIntEsp = new BpmnContainer("espInt");
    procIntEsp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent procIntStart = startCondEvent("espIntStart", "=abort == true");
    procIntStart.setInterrupting(true);
    procIntStart.setEventSubProcessId("espInt");
    procIntEsp.addStartEvent(procIntStart);
    process.attach(procIntEsp);
    process.addFlowElement(procIntEsp);
    process.addFlowElement(procIntStart);

    final BpmnContainer procNonIntEsp = new BpmnContainer("espNonInt");
    procNonIntEsp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent procNonIntStart = startCondEvent("espNonIntStart", "=warn == true");
    procNonIntStart.setInterrupting(false);
    procNonIntStart.setEventSubProcessId("espNonInt");
    procNonIntEsp.addStartEvent(procNonIntStart);
    process.attach(procNonIntEsp);
    process.addFlowElement(procNonIntEsp);
    process.addFlowElement(procNonIntStart);

    final BpmnContainer procSigEsp = new BpmnContainer("espSig");
    procSigEsp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent procSigStart = new BpmnStartEvent("espSigStart");
    procSigStart.setElementType(BpmnElementType.START_EVENT);
    final BpmnSignal sig = new BpmnSignal("sig-esp");
    sig.setSignalName("cancelSig");
    procSigStart.setSignal(sig);
    procSigStart.setInterrupting(false);
    procSigStart.setEventSubProcessId("espSig");
    procSigEsp.addStartEvent(procSigStart);
    process.attach(procSigEsp);
    process.addFlowElement(procSigEsp);
    process.addFlowElement(procSigStart);

    // 嵌套子流程级：带一个边界事件 + 一个中断条件 ESP + 一个非中断条件 ESP
    final BpmnContainer subProc = new BpmnContainer("sub1");
    subProc.setElementType(BpmnElementType.SUB_PROCESS);
    final BpmnStartEvent subNone = new BpmnStartEvent("subNone");
    subNone.setElementType(BpmnElementType.START_EVENT);
    subProc.addStartEvent(subNone);
    final BpmnBoundaryEvent subBoundary = new BpmnBoundaryEvent("subBnd");
    subBoundary.setElementType(BpmnElementType.BOUNDARY_EVENT);
    subBoundary.setInterrupting(false);
    subBoundary.setCondition(scriptEngine.parse("=bndFlag == true"));
    subProc.attach(subBoundary);

    final BpmnContainer subIntEsp = new BpmnContainer("subEspInt");
    subIntEsp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent subIntStart = startCondEvent("subEspIntStart", "=subAbort == true");
    subIntStart.setInterrupting(true);
    subIntStart.setEventSubProcessId("subEspInt");
    subIntEsp.addStartEvent(subIntStart);
    subProc.attach(subIntEsp);

    final BpmnContainer subNonIntEsp = new BpmnContainer("subEspNonInt");
    subNonIntEsp.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent subNonIntStart = startCondEvent("subEspNonIntStart", "=subWarn == true");
    subNonIntStart.setInterrupting(false);
    subNonIntStart.setEventSubProcessId("subEspNonInt");
    subNonIntEsp.addStartEvent(subNonIntStart);
    subProc.attach(subNonIntEsp);

    process.addFlowElement(subProc);
    process.addFlowElement(subNone);
    process.addFlowElement(subBoundary);
    process.addFlowElement(subIntEsp);
    process.addFlowElement(subIntStart);
    process.addFlowElement(subNonIntEsp);
    process.addFlowElement(subNonIntStart);
    when(bpmnRepo.getRuntime(60L)).thenReturn(new ProcessDefinitionRuntime(process, null));

    // 1. 流程级激活期：abort=true 且 warn=true -> 中断优先立即触发 espInt，不建兄弟订阅，也不启动常规开始节点
    final long pi1 = Protocol.encodeShardId(2, 601L);
    final ProcessInstanceRecord piRec1 = seedProcess(pi1, 60L, "esp-proc");
    scopeVars.put(pi1, Map.of("abort", true, "warn", true));
    final BusinessLogRecord<ProcessInstanceRecord> piLog1 =
        logRecord(pi1, ProcessInstanceLifeCycle.ACTIVATED, piRec1, 0L);
    new BpmnProcessElementActivatedProcessor(writer).process(process, piLog1);
    assertEquals(1, activatingActivities.size());
    assertEquals("espInt", activatingActivities.getFirst().getActivityDefinitionKey());
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi1));

    // 2. 流程级运行期：初始 false -> 建立全部 ESP 订阅；non-int D1 边沿翻转；同批双真时中断抑制非中断并清理全部兄弟 ESP
    activatingActivities.clear();
    final long pi2 = Protocol.encodeShardId(2, 602L);
    final ProcessInstanceRecord piRec2 = seedProcess(pi2, 60L, "esp-proc");
    scopeVars.put(pi2, Map.of("abort", false, "warn", false));
    new BpmnProcessElementActivatedProcessor(writer)
        .process(process, logRecord(pi2, ProcessInstanceLifeCycle.ACTIVATED, piRec2, 0L));
    assertTrue(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi2));

    // 非中断 false -> true -> true -> false -> true
    scopeVars.put(pi2, Map.of("abort", false, "warn", true));
    evaluate(pi2, pi2, List.of("warn"));
    assertEquals(1, activatingActivities.size());
    assertEquals("espNonInt", activatingActivities.getFirst().getActivityDefinitionKey());

    evaluate(pi2, pi2, List.of("warn"));
    assertEquals(1, activatingActivities.size());

    scopeVars.put(pi2, Map.of("abort", false, "warn", false));
    evaluate(pi2, pi2, List.of("warn"));
    assertEquals(1, activatingActivities.size());

    // 同批双真：abort=true 且 warn=true -> 仅触发中断 espInt，非中断 espNonInt 被抑制，信号兄弟订阅被卸载
    scopeVars.put(pi2, Map.of("abort", true, "warn", true));
    evaluate(pi2, pi2, List.of("abort", "warn"));
    assertEquals(2, activatingActivities.size());
    assertEquals("espInt", activatingActivities.getLast().getActivityDefinitionKey());
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(pi2));
    final List<Long> procSigs = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorActivitySignalByActivityInstanceId(
            pi2,
            s -> {
              procSigs.add(s.getSignalSubscriptionId());
              return true;
            });
    assertTrue(procSigs.isEmpty());

    // 3. 嵌套子流程级：运行期中断型条件 ESP 触发时仅卸载 ESP 兄弟订阅，必须保留子流程自身 BOUNDARY_EVENT 订阅
    activatingActivities.clear();
    final long pi3 = Protocol.encodeShardId(2, 603L);
    final long subId = Protocol.encodeShardId(2, 604L);
    seedProcess(pi3, 60L, "esp-proc");
    seedActivity(pi3, subId, pi3, "sub1", BpmnElementType.SUB_PROCESS, 60L);
    scopeVars.put(pi3, Map.of("subAbort", false, "subWarn", false, "bndFlag", false));
    new SubProcessElementProcessor(writer)
        .onActivated(
            subProc, new ActivityContent(realRepo.instanceRepository().getRecord(subId), REQ_ID));

    scopeVars.put(pi3, Map.of("subAbort", true, "subWarn", true, "bndFlag", false));
    evaluate(pi3, pi3, List.of("subAbort", "subWarn"));
    assertTrue(
        activatingActivities.stream()
            .anyMatch(a -> "subEspInt".equals(a.getActivityDefinitionKey())));
    assertTrue(
        activatingActivities.stream()
            .noneMatch(a -> "subEspNonInt".equals(a.getActivityDefinitionKey())));

    final List<ConditionalSubscriptionRecord> leftOnSub = new ArrayList<>();
    realRepo
        .conditionalEventRepository()
        .visitorByActivityInstanceId(
            subId,
            r -> {
              final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
              copy.cloneFrom(r);
              leftOnSub.add(copy);
              return true;
            });
    assertEquals(1, leftOnSub.size());
    assertEquals(
        ConditionalSubscriptionType.BOUNDARY_EVENT, leftOnSub.getFirst().getSubscriptionType());
  }

  @Test
  void nestedEventSubProcessImmediateInterruptSkipsInnerStartEvent() {
    final BpmnProcess process = new BpmnProcess("nested-esp-proc");
    final BpmnContainer outer = new BpmnContainer("outerEsp");
    outer.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent outerStart = new BpmnStartEvent("outerStart");
    outerStart.setElementType(BpmnElementType.START_EVENT);
    outer.addStartEvent(outerStart);

    final BpmnContainer inner = new BpmnContainer("innerEsp");
    inner.setElementType(BpmnElementType.EVENT_SUB_PROCESS);
    final BpmnStartEvent innerStart = startCondEvent("innerStart", "=nestedNow == true");
    innerStart.setInterrupting(true);
    innerStart.setEventSubProcessId("innerEsp");
    inner.addStartEvent(innerStart);
    outer.attach(inner);

    process.addFlowElement(outer);
    process.addFlowElement(outerStart);
    process.addFlowElement(inner);
    process.addFlowElement(innerStart);
    when(bpmnRepo.getRuntime(70L)).thenReturn(new ProcessDefinitionRuntime(process, null));

    final long pi = Protocol.encodeShardId(2, 701L);
    final long outerId = Protocol.encodeShardId(2, 702L);
    seedProcess(pi, 70L, "nested-esp-proc");
    seedActivity(pi, outerId, pi, "outerEsp", BpmnElementType.EVENT_SUB_PROCESS, 70L);
    scopeVars.put(pi, Map.of("nestedNow", true));

    new EventSubProcessElementProcessor(writer)
        .onActivated(
            outer, new ActivityContent(realRepo.instanceRepository().getRecord(outerId), REQ_ID));
    verify(actBehavior).onActivated(eq(outer), any(ActivityContent.class));
    assertEquals(1, activatingActivities.size());
    assertEquals("innerEsp", activatingActivities.getFirst().getActivityDefinitionKey());
  }

  private BpmnStartEvent startCondEvent(final String id, final String expr) {
    final BpmnStartEvent start = new BpmnStartEvent(id);
    start.setElementType(BpmnElementType.START_EVENT);
    start.setCondition(scriptEngine.parse(expr));
    return start;
  }

  private ProcessDefinitionRecord defRecord(
      final long defId, final String defKey, final String tenantId, final boolean suspended) {
    return new ProcessDefinitionRecord()
        .setProcessDefinitionId(defId)
        .setProcessDefinitionKey(defKey)
        .setTenantId(tenantId)
        .setSuspension(suspended);
  }

  private int countStartSubs(final String tenantId, final String defKey) {
    final int[] count = {0};
    realRepo
        .conditionalEventRepository()
        .visitorStartConditionalByTenantAndProcessDefinitionKey(
            tenantId,
            defKey,
            _ -> {
              count[0]++;
              return true;
            });
    return count[0];
  }

  private ProcessInstanceRecord seedProcess(
      final long piId, final long defId, final String defKey) {
    final ProcessInstanceRecord pi =
        new ProcessInstanceRecord()
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(defKey)
            .setState(ProcessInstanceState.ACTIVATED)
            .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATED)
            .setTenantId("t1");
    realRepo.processInstanceRepository().save(piId, pi);
    return pi;
  }

  private void seedActivity(
      final long piId,
      final long actId,
      final long parentId,
      final String defKey,
      final BpmnElementType type,
      final long defId) {
    final ActivityInstanceRecord act =
        new ActivityInstanceRecord()
            .setProcessInstanceId(piId)
            .setRootProcessInstanceId(piId)
            .setActivityInstanceId(actId)
            .setParentActivityInstanceId(parentId)
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey("proc")
            .setActivityDefinitionKey(defKey)
            .setActivityDefinitionType(type)
            .setState(ActivityInstanceState.ACTIVE)
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED)
            .setTenantId("t1");
    realRepo.instanceRepository().save(actId, act);
  }

  private void evaluate(
      final long piId, final long changedScopeId, final List<String> changedVarKeys) {
    final ConditionalEvaluateRecord eval =
        new ConditionalEvaluateRecord()
            .setProcessInstanceId(piId)
            .setChangedScopeId(changedScopeId)
            .setChangedVarKeys(changedVarKeys)
            .setTenantId("t1");
    new ConditionalEvaluateProcessor(writer)
        .processRecord(logRecord(piId, ConditionalEvaluateLifeCycle.EVALUATE, eval, 0L));
  }

  private BusinessLogRecord<ConditionalEvaluateRequestRecord> apiLogRecord(
      final ConditionalEvaluateRequestRecord req) {
    return logRecord(-1L, CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST, req, 0L);
  }

  private BusinessLogRecord<ConditionalStartEvaluateRecord> startEvalLogRecord(
      final ConditionalStartEvaluateRecord cmd, final long cursor) {
    return logRecord(-1L, ConditionalStartEvaluateLifeCycle.EVALUATE, cmd, cursor);
  }

  @SuppressWarnings("unchecked")
  private <T extends com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue<T>>
      BusinessLogRecord<T> logRecord(
          final long key, final ValueLifeCycle lc, final T value, final long batchRef) {
    final BusinessLogRecord<T> log = mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(key);
    when(log.getRequestId()).thenReturn(REQ_ID);
    when(log.getValueType()).thenReturn(lc.getValueType());
    when(log.getValue()).thenReturn(value);
    when(log.getBatchOperationReferenceKey()).thenReturn(batchRef);
    return log;
  }
}
