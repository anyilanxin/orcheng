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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent.MessagePublishProperties;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnThrowEventDefinition;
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
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.event.IntermediateThrowEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 1 多重中间抛出事件真实 RocksDB 两阶段原子扇出与零回归测试。 */
class MultipleThrowEventPhase1Test {
  private static final long DEF_ID = 500L;
  private static final long PI_ID = 1000L;
  private static final long AI_ID = 2000L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private ScriptEngine scriptEngine;
  private LogEventWriter writer;
  private VariableBehavior varBehavior;
  private ActivityInstanceBehavior actBehavior;
  private IncidentBehavior incidentBehavior;
  private List<String> emittedEvents;
  private List<Map<String, Object>> emittedPayloads;
  private AtomicLong seq;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("multi-throw-p1").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();

    scriptEngine = ScriptEngineFactory.createScriptEngine();
    seq = new AtomicLong(100L);
    emittedEvents = new ArrayList<>();
    emittedPayloads = new ArrayList<>();

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    actBehavior = mock(ActivityInstanceBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);

    when(writer.getRepository()).thenReturn(realRepo);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.nextShardKey(anyLong())).thenAnswer(_ -> seq.incrementAndGet());

    varBehavior = new VariableBehavior(writer);
    when(behavior.variableBehavior()).thenReturn(varBehavior);
    when(behavior.activityInstanceBehavior()).thenReturn(actBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.inputOutputBehavior()).thenReturn(mock(InputOutputBehavior.class));
    when(behavior.sequenceFlowBehavior()).thenReturn(mock(SequenceFlowBehavior.class));
    when(behavior.batchBehavior()).thenReturn(mock(BatchBehavior.class));

    final CatchEventBehavior catchBehavior =
        new CatchEventBehavior(
            writer, varBehavior, mock(TimerDueDateChecker.class), mock(JobBehavior.class));
    when(behavior.catchEvent()).thenReturn(catchBehavior);

    doAnswer(
            inv -> {
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == MessageDistributeCorrelateLifeCycle.CREATE
                  && payload instanceof final MessageDistributeCorrelateRecord msg) {
                emittedEvents.add("MSG:" + msg.getMessageName() + ":" + msg.getCorrelationKey());
                emittedPayloads.add(msg.getVariables());
              } else if (lc == SignalDistributeCorrelateLifeCycle.CREATE
                  && payload instanceof final SignalDistributeCorrelateRecord sig) {
                emittedEvents.add("SIG:" + sig.getSignalName());
                emittedPayloads.add(sig.getVariables());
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
  void emitsMultipleSignalsInOrderSharingLocalInputVariables() {
    seedVariables(Map.of("globalOnly", "G"), Map.of("localAmt", 15));
    final BpmnIntermediateThrowEvent node = multiNode("thSignals");
    node.addThrowDefinition(sigDef(0, "sigOne"));
    node.addThrowDefinition(sigDef(1, "sigTwo"));

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertEquals(List.of("SIG:sigOne", "SIG:sigTwo"), emittedEvents);
    assertEquals(2, emittedPayloads.size());
    for (final Map<String, Object> payload : emittedPayloads) {
      assertEquals(15, ((Number) payload.get("localAmt")).intValue());
      assertFalse(payload.containsKey("globalOnly"));
    }
    verify(actBehavior).onActivated(node, ctx);
    verify(actBehavior).toCompleting(ctx);
    verify(incidentBehavior, never()).createActivityIncident(any(), any(), any());
  }

  @Test
  void emitsMultipleMessagesInOrderSharingLocalInputVariables() {
    seedVariables(
        Map.of("orderId", "O-10", "customerId", "C-20"), Map.of("localNote", "hi"));
    final BpmnIntermediateThrowEvent node = multiNode("thMessages");
    node.addThrowDefinition(msgDef(0, "msgOne", "=orderId"));
    node.addThrowDefinition(msgDef(1, "msgTwo", "=customerId"));

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertEquals(List.of("MSG:msgOne:O-10", "MSG:msgTwo:C-20"), emittedEvents);
    assertEquals(2, emittedPayloads.size());
    for (final Map<String, Object> payload : emittedPayloads) {
      assertEquals("hi", payload.get("localNote"));
      assertFalse(payload.containsKey("orderId"));
    }
    verify(actBehavior).onActivated(node, ctx);
    verify(actBehavior).toCompleting(ctx);
    verify(incidentBehavior, never()).createActivityIncident(any(), any(), any());
  }

  @Test
  void emitsAllMessagesAndSignalsInOrderSharingLocalInputVariables() {
    seedVariables(
        Map.of("orderId", "O-1", "customerId", "C-9"), Map.of("localAmt", 42));
    final BpmnIntermediateThrowEvent node = multiNode("thMulti");
    node.addThrowDefinition(msgDef(0, "msgA", "=orderId"));
    node.addThrowDefinition(sigDef(1, "sigB"));
    node.addThrowDefinition(msgDef(2, "msgC", "=customerId"));

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertEquals(List.of("MSG:msgA:O-1", "SIG:sigB", "MSG:msgC:C-9"), emittedEvents);
    assertEquals(3, emittedPayloads.size());
    for (final Map<String, Object> payload : emittedPayloads) {
      assertEquals(42, ((Number) payload.get("localAmt")).intValue());
      assertFalse(payload.containsKey("orderId"));
    }
    verify(actBehavior).onActivated(node, ctx);
    verify(actBehavior).toCompleting(ctx);
    verify(incidentBehavior, never()).createActivityIncident(any(), any(), any());
  }

  @Test
  void abortsAtomicallyWithIncidentAndZeroPartialEmitsWhenLaterExpressionFails() {
    seedVariables(Map.of(), Map.of("k", "v"));
    final BpmnIntermediateThrowEvent node = multiNode("thFail");
    node.addThrowDefinition(sigDef(0, "sigOk"));
    node.addThrowDefinition(msgDef(1, "msgBad", "=missingKey"));

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertTrue(emittedEvents.isEmpty());
    verify(actBehavior, never()).toCompleting(ctx);
    verify(incidentBehavior)
        .createActivityIncident(eq(ctx), eq(ActivityInstanceLifeCycle.ACTIVATED), any());
  }

  @Test
  void abortsAtomicallyWithIncidentWhenLaterCorrelationKeyIsBlank() {
    seedVariables(Map.of("emptyKey", "   "), Map.of("k", "v"));
    final BpmnIntermediateThrowEvent node = multiNode("thBlank");
    node.addThrowDefinition(sigDef(0, "sigOk"));
    node.addThrowDefinition(msgDef(1, "msgBlank", "=emptyKey"));

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertTrue(emittedEvents.isEmpty());
    verify(actBehavior, never()).toCompleting(ctx);
    verify(incidentBehavior)
        .createActivityIncident(eq(ctx), eq(ActivityInstanceLifeCycle.ACTIVATED), any());
  }

  @Test
  void singleDefinitionThrowRemainsUnchanged() {
    seedVariables(Map.of(), Map.of());
    final BpmnIntermediateThrowEvent node = new BpmnIntermediateThrowEvent("thSingle");
    node.setElementType(BpmnElementType.INTERMEDIATE_THROW_EVENT);
    node.setEventType(BpmnEventType.SIGNAL);
    final BpmnSignal sig = new BpmnSignal("sigId");
    sig.setSignalName("onlyOne");
    node.setSignal(sig);

    final ActivityContent ctx = activityContext();
    new IntermediateThrowEventProcessor(writer).onActivated(node, ctx);

    assertEquals(List.of("SIG:onlyOne"), emittedEvents);
    verify(actBehavior).onActivated(node, ctx);
    verify(actBehavior).toCompleting(ctx);
  }

  private void seedVariables(
      final Map<String, Object> processVars, final Map<String, Object> localVars) {
    realRepo
        .variableRepository()
        .addOrUpdate(
            PI_ID,
            new VariableRecord()
                .setScopId(PI_ID)
                .setParentScopId(PI_ID)
                .setProcessDefinitionId(DEF_ID)
                .setProcessInstanceId(PI_ID)
                .setVariables(processVars));
    realRepo
        .variableRepository()
        .addOrUpdate(
            AI_ID,
            new VariableRecord()
                .setScopId(AI_ID)
                .setParentScopId(PI_ID)
                .setProcessDefinitionId(DEF_ID)
                .setProcessInstanceId(PI_ID)
                .setVariables(localVars));
  }

  private static BpmnIntermediateThrowEvent multiNode(final String id) {
    final BpmnIntermediateThrowEvent node = new BpmnIntermediateThrowEvent(id);
    node.setElementType(BpmnElementType.INTERMEDIATE_THROW_EVENT);
    node.setEventType(BpmnEventType.MULTIPLE);
    return node;
  }

  private BpmnThrowEventDefinition msgDef(
      final int idx, final String name, final String correlationKeyExpr) {
    final BpmnThrowEventDefinition def = new BpmnThrowEventDefinition(idx, "m" + idx);
    def.setEventType(BpmnEventType.MESSAGE);
    final MessagePublishProperties props = new MessagePublishProperties();
    props.setMessageName(name);
    props.setCorrelationKeyExpression(scriptEngine.parse(correlationKeyExpr));
    def.setMessagePublishProperties(props);
    return def;
  }

  private BpmnThrowEventDefinition sigDef(final int idx, final String name) {
    final BpmnThrowEventDefinition def = new BpmnThrowEventDefinition(idx, "s" + idx);
    def.setEventType(BpmnEventType.SIGNAL);
    final BpmnSignal sig = new BpmnSignal("sigId" + idx);
    sig.setSignalName(name);
    def.setSignal(sig);
    return def;
  }

  private static ActivityContent activityContext() {
    final ActivityInstanceRecord rec =
        new ActivityInstanceRecord()
            .setProcessDefinitionId(DEF_ID)
            .setProcessInstanceId(PI_ID)
            .setParentActivityInstanceId(PI_ID)
            .setActivityInstanceId(AI_ID)
            .setTenantId("t1");
    return new ActivityContent(rec, 999L);
  }
}
