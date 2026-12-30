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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.InputOutputBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.SequenceFlowBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.BoundaryEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.IntermediateCatchEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor.ConditionalEvaluateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.command.variable.processor.VariableRemoveProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.variable.processor.VariableUpdateProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.variable.VariableLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.modules.variable.applier.impl.RocksdbRepositoryVariableCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.variable.applier.impl.RocksdbRepositoryVariableRemovedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.variable.applier.impl.RocksdbRepositoryVariableUpdatedApplierImpl;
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
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 1 真实 RocksDB 测试：中间捕获、中断/非中断边界事件、D1 边沿翻转、作用域隔离与幂等互斥。 */
class ConditionalEventsPhase1Test {
  private static final long DEF_ID = 10L;
  private static final long REQ_ID = 800L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private BusinessRepository repoSpy;
  private LogEventWriter writer;
  private VariableBehavior varBehavior;
  private IncidentBehavior incidentBehavior;
  private ActivityInstanceBehavior actBehavior;
  private BatchBehavior batchBehavior;
  private CatchEventBehavior catchBehavior;
  private ScriptEngine scriptEngine;
  private Map<Long, Map<String, Object>> scopeVars;
  private List<ActivityInstanceRecord> activatingCmds;
  private List<Long> completingCmds;
  private AtomicLong idSeq;

  private BpmnCatchEventElement catchNode;
  private BpmnBoundaryEvent bInt1;
  private BpmnBoundaryEvent bInt2;
  private BpmnBoundaryEvent bNonInt;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cond-p1").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();
    repoSpy = spy(realRepo);

    scriptEngine = ScriptEngineFactory.createScriptEngine();
    final BpmnProcess process = new BpmnProcess("cond-proc");
    catchNode = new BpmnCatchEventElement("icCond");
    catchNode.setElementType(BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    catchNode.setCondition(scriptEngine.parse("=amount > 100"));
    process.addFlowElement(catchNode);

    bInt1 = new BpmnBoundaryEvent("bInt1");
    bInt1.setElementType(BpmnElementType.BOUNDARY_EVENT);
    bInt1.setInterrupting(true);
    bInt1.setCondition(scriptEngine.parse("=abort == true"));
    process.addFlowElement(bInt1);

    bInt2 = new BpmnBoundaryEvent("bInt2");
    bInt2.setElementType(BpmnElementType.BOUNDARY_EVENT);
    bInt2.setInterrupting(true);
    bInt2.setCondition(scriptEngine.parse("=abort2 == true"));
    process.addFlowElement(bInt2);

    bNonInt = new BpmnBoundaryEvent("bNonInt");
    bNonInt.setElementType(BpmnElementType.BOUNDARY_EVENT);
    bNonInt.setInterrupting(false);
    bNonInt.setCondition(scriptEngine.parse("=warn == true"));
    process.addFlowElement(bNonInt);

    final MutableBpmnResourceRepository bpmnRepo = mock(MutableBpmnResourceRepository.class);
    when(bpmnRepo.getRuntime(DEF_ID)).thenReturn(new ProcessDefinitionRuntime(process, null));
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepo);

    idSeq = new AtomicLong(1000L);
    scopeVars = new HashMap<>();
    activatingCmds = new ArrayList<>();
    completingCmds = new ArrayList<>();

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    varBehavior = mock(VariableBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);
    actBehavior = mock(ActivityInstanceBehavior.class);
    batchBehavior = mock(BatchBehavior.class);

    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.nextShardKey()).thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));
    when(writer.nextShardKey(anyLong()))
        .thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));
    when(behavior.variableBehavior()).thenReturn(varBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(actBehavior);
    when(behavior.batchBehavior()).thenReturn(batchBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(mock(InputOutputBehavior.class));
    when(behavior.sequenceFlowBehavior()).thenReturn(mock(SequenceFlowBehavior.class));
    when(behavior.jobBehavior()).thenReturn(mock(JobBehavior.class));

    when(varBehavior.scriptContext(any(ActivityContent.class)))
        .thenAnswer(
            inv -> {
              final ActivityContent ctx = inv.getArgument(0);
              final Map<String, Object> merged = new HashMap<>();
              merged.putAll(scopeVars.getOrDefault(ctx.getProcessInstanceId(), Map.of()));
              merged.putAll(scopeVars.getOrDefault(ctx.getActivityInstanceId(), Map.of()));
              return (com.anyilanxin.orcheng.engine.script.ScriptContext) () -> merged;
            });

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (payload instanceof final ConditionalSubscriptionRecord rec) {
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
                activatingCmds.add(rec);
              } else if (lc == ActivityInstanceLifeCycle.COMPLETING) {
                completingCmds.add(key);
              }
              return null;
            })
        .when(writer)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    doAnswer(
            inv -> {
              final ActivityContent ctx = inv.getArgument(0);
              completingCmds.add(ctx.getActivityInstanceId());
              return null;
            })
        .when(actBehavior)
        .toCompleting(any(ActivityContent.class));

    catchBehavior =
        new CatchEventBehavior(writer, varBehavior, mock(TimerDueDateChecker.class), mock(JobBehavior.class));
    when(behavior.catchEvent()).thenReturn(catchBehavior);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void intermediateCatchImmediateTrueAndWaitThenTrigger() {
    final long piId = Protocol.encodeShardId(2, 100L);
    final long act1 = Protocol.encodeShardId(2, 101L);
    seedProcessAndActivity(piId, act1, "icCond", BpmnElementType.INTERMEDIATE_CATCH_EVENT);

    // 1. 经真实 IntermediateCatchEventProcessor.onActivated：条件初始为 true -> 必须先 onActivated 再 toCompleting，且不建订阅
    scopeVars.put(piId, Map.of("amount", 150));
    final ActivityContent ctx1 =
        new ActivityContent(realRepo.instanceRepository().getRecord(act1), REQ_ID);
    new IntermediateCatchEventProcessor(writer).onActivated(catchNode, ctx1);
    final var ordered = inOrder(actBehavior);
    ordered.verify(actBehavior).onActivated(catchNode, ctx1);
    ordered.verify(actBehavior).toCompleting(ctx1);
    assertEquals(List.of(act1), completingCmds);
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));

    // 2. 条件初始为 false/缺失 -> 建订阅等待；后续变量满足后触发并删订阅
    completingCmds.clear();
    final long act2 = Protocol.encodeShardId(2, 102L);
    seedActivity(piId, act2, piId, "icCond", BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    scopeVars.put(piId, Map.of());
    final ActivityContent ctx2 =
        new ActivityContent(realRepo.instanceRepository().getRecord(act2), REQ_ID);
    new IntermediateCatchEventProcessor(writer).onActivated(catchNode, ctx2);
    assertTrue(completingCmds.isEmpty());
    assertTrue(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));

    // 变量更新为 amount=200 -> 命中并消费订阅
    scopeVars.put(piId, Map.of("amount", 200));
    evaluate(piId, piId, List.of("amount"));
    assertEquals(List.of(act2), completingCmds);
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));
  }

  @Test
  void nonInterruptingBoundaryEdgeTriggerSemanticsAndHostCleanup() {
    final long piId = Protocol.encodeShardId(2, 200L);
    final long hostId = Protocol.encodeShardId(2, 201L);
    seedProcessAndActivity(piId, hostId, "u1", BpmnElementType.USER_TASK);

    // 激活期已为 true -> 立即触发 1 次分支，宿主保留且订阅持久化 lastEvaluated=true
    scopeVars.put(piId, Map.of("warn", true));
    final ActivityContent hostCtx =
        new ActivityContent(realRepo.instanceRepository().getRecord(hostId), REQ_ID);
    assertTrue(catchBehavior.subscribeBoundaryEvent(List.of(bNonInt), hostCtx).isRight());
    assertEquals(1, activatingCmds.size());
    assertEquals("bNonInt", activatingCmds.getFirst().getActivityDefinitionKey());
    assertTrue(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));

    // true -> true：不重复触发
    evaluate(piId, piId, List.of("warn"));
    assertEquals(1, activatingCmds.size());

    // 无关变量变动（剪枝）仍不触发
    evaluate(piId, piId, List.of("other"));
    assertEquals(1, activatingCmds.size());

    // true -> false（含变量 REMOVED 空 changedVarKeys）：重置武装 lastEvaluated=false，不触发
    scopeVars.put(piId, Map.of());
    evaluate(piId, piId, List.of());
    assertEquals(1, activatingCmds.size());

    // false -> true：再次触发第 2 次分支
    scopeVars.put(piId, Map.of("warn", true));
    evaluate(piId, piId, List.of("warn"));
    assertEquals(2, activatingCmds.size());

    // 宿主完成/终止 -> 卸载条件边界订阅
    catchBehavior.unsubscribeEvent(hostCtx);
    assertFalse(realRepo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));
  }

  @Test
  void interruptingBoundaryMutexAndActivationImmediateTrueAndScopeIsolation() {
    final long piId = Protocol.encodeShardId(2, 300L);
    final long hostId = Protocol.encodeShardId(2, 301L);
    final long siblingId = Protocol.encodeShardId(2, 302L);
    seedProcessAndActivity(piId, hostId, "u1", BpmnElementType.USER_TASK);
    seedActivity(piId, siblingId, piId, "u2", BpmnElementType.USER_TASK);

    // 初始均为 false：刻意先挂非中断 bNonInt（ID 更小），再挂两个中断边界 bInt1/bInt2（ID 更大）
    scopeVars.put(piId, Map.of("abort", false, "abort2", false, "warn", false));
    final ActivityContent hostCtx =
        new ActivityContent(realRepo.instanceRepository().getRecord(hostId), REQ_ID);
    assertTrue(
        catchBehavior.subscribeBoundaryEvent(List.of(bNonInt, bInt1, bInt2), hostCtx).isRight());
    assertEquals(0, activatingCmds.size());

    // 兄弟作用域局部变更 -> 严格隔离不触发
    scopeVars.put(siblingId, Map.of("abort", true));
    evaluate(piId, siblingId, List.of("abort"));
    assertEquals(0, activatingCmds.size());

    // 同轮两个中断 + 一个非中断同时转 true -> 确定性优先中断，至多触发 1 个中断边界（不得先触发 ID 更小的 bNonInt）
    scopeVars.put(piId, Map.of("abort", true, "abort2", true, "warn", true));
    evaluate(piId, piId, List.of("abort", "abort2", "warn"));
    assertEquals(1, activatingCmds.size());
    assertEquals("bInt1", activatingCmds.getFirst().getActivityDefinitionKey());

    // 宿主已非 ACTIVE 时 BoundaryEventProcessor.onActivating 在写输入/落活动实例前幂等跳过（零孤儿活动）
    final ActivityInstanceRecord deadHost = realRepo.instanceRepository().getRecord(hostId);
    deadHost.setState(ActivityInstanceState.TERMINATED);
    realRepo.instanceRepository().update(hostId, deadHost);
    final InputOutputBehavior io = writer.behavior().inputOutputBehavior();
    when(io.createActivityInput(any(), any())).thenReturn(Either.right(true));
    final ActivityInstanceRecord skippedBoundary = activatingCmds.getFirst();
    new BoundaryEventProcessor(writer)
        .onActivating(bInt1, new ActivityContent(skippedBoundary, REQ_ID));
    assertNull(
        realRepo.instanceRepository().getRecord(skippedBoundary.getActivityInstanceId()));
    verify(io, never()).createActivityInput(any(), any());
    verify(actBehavior, never()).onActivatingNoListener(any(), any());
    verify(batchBehavior, never())
        .createActivityDirectTerminatedBatch(anyLong(), any(), any(), any(), any());

    // 激活期中断条件即刻命中 -> 只触发 1 个中断边界，不建订阅
    final long host2 = Protocol.encodeShardId(2, 303L);
    seedActivity(piId, host2, piId, "u1", BpmnElementType.USER_TASK);
    activatingCmds.clear();
    final long beforeSubs = countSubs(piId);
    catchBehavior.subscribeBoundaryEvent(
        List.of(bInt1, bInt2),
        new ActivityContent(realRepo.instanceRepository().getRecord(host2), REQ_ID));
    assertEquals(1, activatingCmds.size());
    assertEquals(beforeSubs, countSubs(piId));
  }

  @Test
  void invalidConditionExpressionCreatesIncident() {
    final long piId = Protocol.encodeShardId(2, 400L);
    final long actId = Protocol.encodeShardId(2, 401L);
    seedProcessAndActivity(piId, actId, "icCond", BpmnElementType.INTERMEDIATE_CATCH_EVENT);
    catchNode.setCondition(scriptEngine.parse("=amount + 1"));
    scopeVars.put(piId, Map.of("amount", 10));
    catchBehavior.subscribeCatchEvent(
        catchNode, new ActivityContent(realRepo.instanceRepository().getRecord(actId), REQ_ID));
    verify(incidentBehavior, times(0)).createActivityIncident(any(), any(), any());

    // 重评期表达式返回非布尔 -> 挂 Incident
    catchNode.setCondition(scriptEngine.parse("=amount > 100"));
    scopeVars.put(piId, Map.of("amount", 50));
    assertTrue(
        catchBehavior
            .subscribeCatchEvent(
                catchNode, new ActivityContent(realRepo.instanceRepository().getRecord(actId), REQ_ID))
            .isRight());
    catchNode.setCondition(scriptEngine.parse("=amount + 1"));
    evaluate(piId, piId, List.of("amount"));
    verify(incidentBehavior, times(1))
        .createActivityIncident(any(), eq(ActivityInstanceLifeCycle.ACTIVATED), any());
  }

  @Test
  void variableRemoveAndUpdateUseExactDeltaKeysAndSkipReservedOrUnsubscribed() {
    final long piId = Protocol.encodeShardId(2, 500L);
    final long hostId = Protocol.encodeShardId(2, 501L);
    final long noSubPiId = Protocol.encodeShardId(2, 600L);
    seedProcessAndActivity(piId, hostId, "u1", BpmnElementType.USER_TASK);
    seedProcessAndActivity(
        noSubPiId, Protocol.encodeShardId(2, 601L), "u1", BpmnElementType.USER_TASK);

    // 使用真实 LogEventWriter.enqueueConditionalEvaluateIfNeeded 与真实 Variable appliers
    final var varCreated = new RocksdbRepositoryVariableCreatedApplierImpl(realRepo);
    final var varUpdated = new RocksdbRepositoryVariableUpdatedApplierImpl(realRepo);
    final var varRemoved = new RocksdbRepositoryVariableRemovedApplierImpl(realRepo);
    final List<ConditionalEvaluateRecord> queuedEvaluates = new ArrayList<>();

    final var repoFactory =
        mock(com.anyilanxin.orcheng.store.business.BusinessRepositoryFactory.class);
    when(repoFactory.create()).thenReturn(realRepo);
    final LogEventWriter realWriter =
        spy(
            new LogEventWriter(
                repoFactory,
                mock(com.anyilanxin.orcheng.actor.scheduling.TimerClock.class),
                realRepo,
                null,
                mock(RaftPartitionShards.class),
                1,
                null,
                null,
                null,
                new SimpleMeterRegistry()));
    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == VariableLifeCycle.CREATED) {
                varCreated.applyState(key, (VariableRecord) payload);
              } else if (lc == VariableLifeCycle.UPDATED) {
                varUpdated.applyState(key, (VariableRecord) payload);
              } else if (lc == VariableLifeCycle.REMOVED) {
                varRemoved.applyState(key, (VariableRecord) payload);
              } else if (payload instanceof final ConditionalSubscriptionRecord rec) {
                realRepo.getAppliers().applyState(key, lc.getValueType(), lc, rec);
              }
              return null;
            })
        .when(realWriter)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());
    doAnswer(
            inv -> {
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == ConditionalEvaluateLifeCycle.EVALUATE
                  && payload instanceof final ConditionalEvaluateRecord evalRec) {
                queuedEvaluates.add(evalRec);
              }
              return null;
            })
        .when(realWriter)
        .addCommand(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    // (d) 无条件订阅流程写变量 -> 零 ConditionalEvaluate 入队
    final VariableUpdateProcessor updateProc = new VariableUpdateProcessor(realWriter);
    final VariableRemoveProcessor removeProc = new VariableRemoveProcessor(realWriter);
    updateProc.processRecord(
        mockVarLogRecord(
            noSubPiId,
            new VariableRecord()
                .setScopId(noSubPiId)
                .setProcessInstanceId(noSubPiId)
                .setVariables(Map.of("warn", true))));
    assertTrue(queuedEvaluates.isEmpty());

    // 为 piId 挂非中断边界（初始 warn=true -> lastEvaluated=true）
    scopeVars.put(piId, Map.of("warn", true));
    assertTrue(
        catchBehavior
            .subscribeBoundaryEvent(
                List.of(bNonInt),
                new ActivityContent(realRepo.instanceRepository().getRecord(hostId), REQ_ID))
            .isRight());

    // (c) 含普通变量的作用域上仅写 ___orcheng_ 保留变量 -> 零 ConditionalEvaluate 入队
    updateProc.processRecord(
        mockVarLogRecord(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setProcessInstanceId(piId)
                .setVariables(Map.of("a", 1, "warn", true))));
    queuedEvaluates.clear();
    updateProc.processRecord(
        mockVarLogRecord(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setProcessInstanceId(piId)
                .setVariables(Map.of(VariableBehavior.ENGINE_RESERVED_PREFIX + "internal", 99))));
    assertTrue(queuedEvaluates.isEmpty());

    // (a) {a: 1, warn: true} 经 VariableRemoveProcessor 删除 "warn" -> 携带真实 delta ["warn"] 并重武装 lastEvaluated=false
    removeProc.processRecord(
        mockVarLogRecord(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setProcessInstanceId(piId)
                .setVariables(Map.of("warn", true))));
    assertEquals(1, queuedEvaluates.size());
    assertEquals(List.of("warn"), queuedEvaluates.getFirst().getChangedVarKeys());
    scopeVars.put(piId, Map.of("a", 1));
    evaluate(piId, piId, queuedEvaluates.removeFirst().getChangedVarKeys());
    assertFalse(firstSub(piId).isLastEvaluated());

    // (b) {___orcheng_x: 1, warn: true} 删除 "warn" -> 同样携带真实 delta ["warn"] 重武装 lastEvaluated=false
    final ConditionalSubscriptionRecord sub = firstSub(piId);
    sub.setLastEvaluated(true);
    realRepo.conditionalEventRepository().update(sub.getConditionalSubscriptionId(), sub);
    realRepo
        .variableRepository()
        .addOrUpdate(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setParentScopId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessInstanceId(piId)
                .setVariables(
                    Map.of(VariableBehavior.ENGINE_RESERVED_PREFIX + "x", 1, "warn", true)));
    removeProc.processRecord(
        mockVarLogRecord(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setProcessInstanceId(piId)
                .setVariables(Map.of("warn", true))));
    assertEquals(1, queuedEvaluates.size());
    assertEquals(List.of("warn"), queuedEvaluates.getFirst().getChangedVarKeys());
    scopeVars.put(piId, Map.of(VariableBehavior.ENGINE_RESERVED_PREFIX + "x", 1));
    evaluate(piId, piId, queuedEvaluates.removeFirst().getChangedVarKeys());
    assertFalse(firstSub(piId).isLastEvaluated());

    // (e) 整 scope 清空（空 variables） -> evaluateAll=true（空 changedVarKeys）跳过剪枝并重武装
    final ConditionalSubscriptionRecord sub2 = firstSub(piId);
    sub2.setLastEvaluated(true);
    realRepo.conditionalEventRepository().update(sub2.getConditionalSubscriptionId(), sub2);
    removeProc.processRecord(
        mockVarLogRecord(
            piId,
            new VariableRecord()
                .setScopId(piId)
                .setProcessInstanceId(piId)
                .setVariables(Map.of())));
    assertEquals(1, queuedEvaluates.size());
    assertTrue(queuedEvaluates.getFirst().getChangedVarKeys().isEmpty());
    scopeVars.put(piId, Map.of());
    evaluate(piId, piId, queuedEvaluates.removeFirst().getChangedVarKeys());
    assertFalse(firstSub(piId).isLastEvaluated());
  }

  private ConditionalSubscriptionRecord firstSub(final long piId) {
    final List<ConditionalSubscriptionRecord> list = new ArrayList<>();
    realRepo
        .conditionalEventRepository()
        .visitorByProcessInstanceId(
            piId,
            r -> {
              final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
              copy.cloneFrom(r);
              list.add(copy);
              return false;
            });
    return list.getFirst();
  }

  @SuppressWarnings("unchecked")
  private static BusinessLogRecord<VariableRecord> mockVarLogRecord(
      final long key, final VariableRecord value) {
    final BusinessLogRecord<VariableRecord> log = mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(key);
    when(log.getRequestId()).thenReturn(REQ_ID);
    when(log.getValue()).thenReturn(value);
    return log;
  }

  private void evaluate(
      final long piId, final long changedScopeId, final List<String> changedVarKeys) {
    final ConditionalEvaluateRecord rec =
        new ConditionalEvaluateRecord()
            .setProcessInstanceId(piId)
            .setChangedScopeId(changedScopeId)
            .setChangedVarKeys(changedVarKeys)
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<ConditionalEvaluateRecord> log = mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(piId);
    when(log.getRequestId()).thenReturn(REQ_ID);
    when(log.getValue()).thenReturn(rec);
    new ConditionalEvaluateProcessor(writer).processRecord(log);
  }

  private long countSubs(final long piId) {
    final long[] count = {0};
    realRepo
        .conditionalEventRepository()
        .visitorByProcessInstanceId(
            piId,
            _ -> {
              count[0]++;
              return true;
            });
    return count[0];
  }

  private void seedProcessAndActivity(
      final long piId,
      final long actId,
      final String defKey,
      final BpmnElementType type) {
    realRepo
        .processInstanceRepository()
        .save(
            piId,
            new ProcessInstanceRecord()
                .setProcessInstanceId(piId)
                .setRootProcessInstanceId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("cond-proc")
                .setTenantId("t1")
                .setState(ProcessInstanceState.ACTIVATED)
                .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATED));
    seedActivity(piId, actId, piId, defKey, type);
  }

  private void seedActivity(
      final long piId,
      final long actId,
      final long parentId,
      final String defKey,
      final BpmnElementType type) {
    realRepo
        .instanceRepository()
        .save(
            actId,
            new ActivityInstanceRecord()
                .setActivityInstanceId(actId)
                .setParentActivityInstanceId(parentId)
                .setProcessInstanceId(piId)
                .setRootProcessInstanceId(piId)
                .setProcessDefinitionId(DEF_ID)
                .setProcessDefinitionKey("cond-proc")
                .setActivityDefinitionKey(defKey)
                .setActivityDefinitionType(type)
                .setTenantId("t1")
                .setState(ActivityInstanceState.ACTIVE)
                .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));
  }
}
