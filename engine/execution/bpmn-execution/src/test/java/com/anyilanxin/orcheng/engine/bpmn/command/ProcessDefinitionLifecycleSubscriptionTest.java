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
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor.DeploymentDeleteProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.message.processor.MessageSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.processdefinition.processor.ActivateProcessDefinitionDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.processdefinition.processor.DeleteProcessDefinitionDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.processdefinition.processor.SuspendProcessDefinitionDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.message.processor.MessageCorrelationApiProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.MutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.applier.impl.RocksdbRepositoryActivateProcessDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.applier.impl.RocksdbRepositoryDeleteProcessDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.applier.impl.RocksdbRepositoryFromDistributeActivateProcessDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.applier.impl.RocksdbRepositorySuspendProcessDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionDistributeCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionDistributeCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalDistributeCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.timer.applier.impl.RocksdbRepositoryTimerCancelApplierImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 2 测试：流程定义挂起/激活/删除/部署删除的启动订阅联动（真实 BpmnResourceRepository + appliers）、启动护栏、启动同步门控。 */
class ProcessDefinitionLifecycleSubscriptionTest {
  private static final long REQ_ID = 600L;

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository realRepo;
  private MutableBpmnResourceRepository bpmnRepoSpy;
  private LogEventWriter writer;
  private TimerDueDateChecker timerChecker;
  private ProcessDefinitionBehavior defBehavior;
  private AtomicLong idSeq;
  private List<ValueLifeCycle> emittedDefEvents;
  private List<TimerEventRecord> canceledTimers;
  private long msgStartId;
  private long sigStartId;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("def-life").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    realRepo =
        new RocksdbBusinessRepositoryFactory(db, partitionShards, null, new SimpleMeterRegistry())
            .create();
    bpmnRepoSpy = spy(realRepo.bpmnResourceRepository());
    final BusinessRepository repoSpy = spy(realRepo);
    when(repoSpy.bpmnResourceRepository()).thenReturn(bpmnRepoSpy);

    idSeq = new AtomicLong(800L);
    msgStartId = Protocol.encodeShardId(ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD, 101L);
    sigStartId = Protocol.encodeShardId(ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD, 102L);
    emittedDefEvents = new ArrayList<>();
    canceledTimers = new ArrayList<>();

    writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.getRepository()).thenReturn(repoSpy);
    when(writer.behavior()).thenReturn(behavior);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.millis()).thenReturn(55555L);
    when(writer.nextShardKey()).thenAnswer(_ -> Protocol.encodeShardId(2, idSeq.incrementAndGet()));
    when(writer.nextGlobalKey())
        .thenAnswer(
            _ ->
                Protocol.encodeShardId(
                    ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD, idSeq.incrementAndGet()));

    defBehavior = new ProcessDefinitionBehavior(writer, mock(CatchEventBehavior.class));
    when(behavior.processDefinitionBehavior()).thenReturn(defBehavior);
    when(behavior.variableBehavior()).thenReturn(mock(VariableBehavior.class));
    when(behavior.catchEvent()).thenReturn(mock(CatchEventBehavior.class));
    when(behavior.distributeSerialBehavior()).thenReturn(mock(DistributeSerialBehavior.class));

    final var defActivate = new RocksdbRepositoryActivateProcessDefinitionApplierImpl(realRepo);
    final var defDistActivate =
        new RocksdbRepositoryFromDistributeActivateProcessDefinitionApplierImpl(realRepo);
    final var defSuspend = new RocksdbRepositorySuspendProcessDefinitionApplierImpl(realRepo);
    final var defDelete = new RocksdbRepositoryDeleteProcessDefinitionApplierImpl(realRepo);
    final var msgCreated = new RocksdbRepositoryMessageSubscriptionCreatedApplierImpl(realRepo);
    final var msgDistCreated =
        new RocksdbRepositoryMessageSubscriptionDistributeCreatedApplierImpl(realRepo);
    final var msgCanceled = new RocksdbRepositoryMessageSubscriptionCancelledApplierImpl(realRepo);
    final var msgDistCanceled =
        new RocksdbRepositoryMessageSubscriptionDistributeCancelledApplierImpl(realRepo);
    final var sigCreated = new RocksdbRepositorySignalCreatedApplierImpl(realRepo);
    final var sigDistCreated = new RocksdbRepositorySignalDistributeCreatedApplierImpl(realRepo);
    final var sigCanceled = new RocksdbRepositorySignalCancelledApplierImpl(realRepo);
    final var sigDistCanceled = new RocksdbRepositorySignalDistributeCancelledApplierImpl(realRepo);
    final var timerCanceled = new RocksdbRepositoryTimerCancelApplierImpl(realRepo);

    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc instanceof final ProcessDefinitionLifeCycle defLc) {
                emittedDefEvents.add(defLc);
                final ProcessDefinitionRecord rec = (ProcessDefinitionRecord) payload;
                if (defLc == ProcessDefinitionLifeCycle.ACTIVATED) {
                  defActivate.applyState(key, rec);
                } else if (defLc == ProcessDefinitionLifeCycle.ACTIVATED_DISTRIBUTE) {
                  defDistActivate.applyState(key, rec);
                } else if (defLc == ProcessDefinitionLifeCycle.SUSPENDED) {
                  defSuspend.applyState(key, rec);
                } else if (defLc == ProcessDefinitionLifeCycle.DELETED) {
                  defDelete.applyState(key, rec);
                }
              } else if (lc == MessageSubscriptionLifeCycle.CREATED) {
                msgCreated.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.DISTRIBUTE_CREATED) {
                msgDistCreated.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.CANCELED) {
                msgCanceled.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == MessageSubscriptionLifeCycle.DISTRIBUTE_CANCELED) {
                msgDistCanceled.applyState(key, (MessageSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CREATED) {
                sigCreated.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.DISTRIBUTE_CREATED) {
                sigDistCreated.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.CANCELED) {
                sigCanceled.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == SignalSubscriptionLifeCycle.DISTRIBUTE_CANCELED) {
                sigDistCanceled.applyState(key, (SignalSubscriptionRecord) payload);
              } else if (lc == TimerLifeCycle.CANCELED) {
                canceledTimers.add((TimerEventRecord) payload);
                timerCanceled.applyState(key, (TimerEventRecord) payload);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void suspendActivateAndDeleteProcessDefinitionSyncStartSubscriptionsWithRealAppliers() {
    final ProcessDefinitionRecord def = definitionRecord(10L, "orderProc", false);
    saveDefinitionWithResource(10L, def);
    seedStartSubscriptions(10L, "orderProc", msgStartId, sigStartId);

    // 1) 挂起 -> 真实 applier 更新 suspension=true 并取消启动订阅
    new SuspendProcessDefinitionDistributeProcessor(writer)
        .processRecordNew(mockLogRecord(10L, def));
    assertTrue(realRepo.bpmnResourceRepository().get("orderProc", "t1").isSuspension());
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isEmpty());

    // 2) 非分区 1 经 ACTIVATED_DISTRIBUTE 重新激活 -> 真实 Distribute applier 更新 suspension=false 并恢复订阅
    final ProcessDefinitionRecord activateCmd = definitionRecord(10L, "orderProc", true);
    new ActivateProcessDefinitionDistributeProcessor(writer)
        .processRecordDistribute(mockLogRecord(10L, activateCmd));
    assertFalse(realRepo.bpmnResourceRepository().get("orderProc", "t1").isSuspension());
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isPresent());
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isPresent());

    // 3) 存在更新版本 v2 (id=11) 时，激活旧版 v1 不得恢复订阅；挂起/删除旧版 v1 不得误删 v2 订阅
    final long v2MsgId =
        Protocol.encodeShardId(ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD, 201L);
    final long v2SigId =
        Protocol.encodeShardId(ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD, 202L);
    final long v1TimerId = Protocol.encodeShardId(2, 203L);
    final long v2TimerId = Protocol.encodeShardId(2, 204L);
    final ProcessDefinitionRecord newerDef = definitionRecord(11L, "orderProc", false);
    saveDefinitionWithResource(11L, newerDef);
    seedStartSubscriptions(11L, "orderProc", v2MsgId, v2SigId);
    seedStartTimer(v1TimerId, 10L, "orderProc");
    seedStartTimer(v2TimerId, 11L, "orderProc");

    new SuspendProcessDefinitionDistributeProcessor(writer)
        .processRecordNew(mockLogRecord(10L, def));
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isEmpty());
    assertTrue(realRepo.messageEventRepository().query(v2MsgId).isPresent());
    assertTrue(realRepo.signalEventRepository().query(v2SigId).isPresent());
    assertEquals(1, canceledTimers.size());
    assertEquals(v1TimerId, canceledTimers.getFirst().getTimerId());
    assertEquals(TimerState.CANCELED, canceledTimers.getFirst().getState());
    assertEquals(55555L, canceledTimers.getFirst().getEndTime());

    // 旧版 v1 重新激活不得覆盖 v2 订阅
    new ActivateProcessDefinitionDistributeProcessor(writer)
        .processRecordNew(mockLogRecord(10L, def));
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());
    assertTrue(realRepo.messageEventRepository().query(v2MsgId).isPresent());

    // 4) 删除旧版 v1 -> 仅取消 v1 订阅，v2 订阅完好无损
    new DeleteProcessDefinitionDistributeProcessor(writer)
        .processRecordDistribute(mockLogRecord(10L, def));
    assertTrue(emittedDefEvents.contains(ProcessDefinitionLifeCycle.DELETED));
    assertTrue(realRepo.messageEventRepository().query(v2MsgId).isPresent());
    assertTrue(realRepo.signalEventRepository().query(v2SigId).isPresent());
  }

  @Test
  void activateWithEmptyStarterEventsFallsBackToRuntimeModelOnSourcePartition() {
    final ProcessDefinitionRecord emptyDef =
        new ProcessDefinitionRecord()
            .setProcessDefinitionId(15L)
            .setProcessDefinitionKey("emptyStarterProc")
            .setResourceDefinitionId(1500L)
            .setResource(minimalBpmn("emptyStarterProc"))
            .setTenantId("t1")
            .setSuspension(true);
    saveDefinitionWithResource(15L, emptyDef);

    final BpmnProcess model = new BpmnProcess("emptyStarterProc");
    final BpmnStartEvent ms = new BpmnStartEvent("ms");
    final BpmnMessage msg = new BpmnMessage("m-id");
    msg.setMessageName("lazyStartMsg");
    ms.setMessage(msg);
    model.addStartEvent(ms);
    final BpmnStartEvent ss = new BpmnStartEvent("ss");
    final BpmnSignal sig = new BpmnSignal("s-id");
    sig.setSignalName("lazyStartSig");
    ss.setSignal(sig);
    model.addStartEvent(ss);
    final ProcessDefinitionRuntime runtime = mock(ProcessDefinitionRuntime.class);
    when(runtime.executableProcess()).thenReturn(model);
    when(bpmnRepoSpy.getRuntime(15L)).thenReturn(runtime);

    new ActivateProcessDefinitionDistributeProcessor(writer)
        .processRecordNew(mockLogRecord(15L, emptyDef));

    assertEquals(2, emptyDef.starterEvents().size());
    final List<MessageSubscriptionRecord> msgSubs = new ArrayList<>();
    realRepo
        .messageEventRepository()
        .visitorStartMessage(
            "lazyStartMsg",
            "t1",
            r -> {
              msgSubs.add(r);
              return true;
            });
    assertEquals(1, msgSubs.size());
    final List<SignalSubscriptionRecord> sigSubs = new ArrayList<>();
    realRepo
        .signalEventRepository()
        .visitorStartSignal(
            "lazyStartSig",
            "t1",
            r -> {
              sigSubs.add(r);
              return true;
            });
    assertEquals(1, sigSubs.size());
  }

  @Test
  void deploymentDeleteDispatchesThroughProcessRecordForBothLocalAndDistribute() {
    final DeploymentRecord deployment = new DeploymentRecord();
    final ProcessDefinitionRecord def = definitionRecord(10L, "orderProc", false);
    final var buf = new org.agrona.concurrent.UnsafeBuffer(new byte[def.getLength()]);
    def.write(buf, 0);
    deployment.processDefinitions().add().wrap(buf, 0, def.getLength());
    saveDefinitionWithResource(10L, def);
    seedStartSubscriptions(10L, "orderProc", msgStartId, sigStartId);

    // 经父基类 processRecord(...) 分发 DELETE
    final BusinessLogRecord<DeploymentRecord> deleteLog = mockLogRecord(1L, deployment);
    when(deleteLog.getValueState()).thenReturn(DeploymentLifeCycle.DELETE);
    new DeploymentDeleteProcessor(writer).processRecord(deleteLog);
    verify(writer)
        .adResponse(
            eq(CommandApiDeploymentValueLifeCycle.DELETE_RESPONSE),
            eq(REQ_ID),
            org.mockito.ArgumentMatchers.any(
                com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.delete
                    .DeploymentDeleteResponseRecord.class));
    assertTrue(emittedDefEvents.contains(ProcessDefinitionLifeCycle.DELETED));
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isEmpty());

    // 经父基类 processRecord(...) 分发 DELETED_DISTRIBUTE
    emittedDefEvents.clear();
    seedStartSubscriptions(10L, "orderProc", msgStartId, sigStartId);
    final BusinessLogRecord<DeploymentRecord> distDeleteLog = mockLogRecord(1L, deployment);
    when(distDeleteLog.getValueState()).thenReturn(DeploymentLifeCycle.DELETED_DISTRIBUTE);
    new DeploymentDeleteProcessor(writer).processRecord(distDeleteLog);
    assertTrue(emittedDefEvents.contains(ProcessDefinitionLifeCycle.DELETED_DISTRIBUTE));
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isEmpty());
  }

  @Test
  void staleSuspendedOrSupersededStartEventSubscriptionsAreRejectedAndCanceled() {
    seedStartSubscriptions(10L, "orderProc", msgStartId, sigStartId);
    // 真实 RocksDB 存储挂起定义
    saveDefinitionWithResource(10L, definitionRecord(10L, "orderProc", true));

    final MessageDistributeCorrelateRecord msgCmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 910L))
            .setMessageName("startMsg")
            .setCorrelationKey("")
            .setTenantId("t1");
    new MessageSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(msgCmd.getDistributeMessageSubscriptionId(), msgCmd));
    assertEquals(MessageDistributeCorrelateLifeCycle.FAILED, msgCmd.getLifeCycle());
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isEmpty());

    final SignalDistributeCorrelateRecord sigCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 911L))
            .setSignalName("startSig")
            .setTenantId("t1");
    new SignalSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(sigCmd.getDistributeSignalSubscriptionId(), sigCmd));
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isEmpty());

    verify(writer, never())
        .addCommand(anyLong(), eq(ProcessInstanceLifeCycle.ACTIVATING), anyLong(), any());
  }

  @Test
  void startupSyncGateBlocksStartMessagesAndStartSignalsWhenClosed() {
    when(timerChecker.isStartTimerGateOpen()).thenReturn(false);
    saveDefinitionWithResource(10L, definitionRecord(10L, "orderProc", false));
    seedStartSubscriptions(10L, "orderProc", msgStartId, sigStartId);

    // 1) Message API 拒绝空关联键启动消息
    final MessageCorrelationRequestRecord startReq =
        new MessageCorrelationRequestRecord()
            .setMessageName("startMsg")
            .setCorrelationKey("")
            .setTenantId("t1");
    new MessageCorrelationApiProcessor(writer).processRecord(mockLogRecord(1L, startReq));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(-1), contains("分区启动同步尚未就绪"));

    // 2) MessageCorrelate 关闸期拒绝启动消息且不误删全局启动订阅
    final MessageDistributeCorrelateRecord msgCmd =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(Protocol.encodeShardId(2, 920L))
            .setMessageName("startMsg")
            .setCorrelationKey("")
            .setTenantId("t1");
    new MessageSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(msgCmd.getDistributeMessageSubscriptionId(), msgCmd));
    assertEquals(MessageDistributeCorrelateLifeCycle.FAILED, msgCmd.getLifeCycle());
    assertTrue(realRepo.messageEventRepository().query(msgStartId).isPresent());

    // 3) SignalCorrelate 关闸期跳过全局启动信号订阅且不误删
    final SignalDistributeCorrelateRecord sigCmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 921L))
            .setSignalName("startSig")
            .setTenantId("t1");
    new SignalSubscriptionCorrelateProcessor(writer)
        .processRecordNew(mockLogRecord(sigCmd.getDistributeSignalSubscriptionId(), sigCmd));
    assertTrue(realRepo.signalEventRepository().query(sigStartId).isPresent());
    verify(writer, never())
        .addCommand(anyLong(), eq(ProcessInstanceLifeCycle.ACTIVATING), anyLong(), any());
  }

  private ProcessDefinitionRecord definitionRecord(
      final long defId, final String defKey, final boolean suspended) {
    final ProcessDefinitionRecord def =
        new ProcessDefinitionRecord()
            .setProcessDefinitionId(defId)
            .setProcessDefinitionKey(defKey)
            .setResourceDefinitionId(defId * 100L)
            .setResource(minimalBpmn(defKey))
            .setTenantId("t1")
            .setSuspension(suspended);
    def.starterEvents()
        .add()
        .setStartEventId(msgStartId)
        .setType(StartEventType.MESSAGE)
        .setStartEventName("startMsg")
        .setActivityDefinitionKey("ms1");
    def.starterEvents()
        .add()
        .setStartEventId(sigStartId)
        .setType(StartEventType.SIGNAL)
        .setStartEventName("startSig")
        .setActivityDefinitionKey("ss1");
    return def;
  }

  private void saveDefinitionWithResource(final long defId, final ProcessDefinitionRecord def) {
    final long resId = def.getResourceDefinitionId();
    final byte[] xml = minimalBpmn(def.getProcessDefinitionKey());
    realRepo
        .byteArrayResourceRepository()
        .save(
            resId,
            new com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment
                    .ResourceDefinitionRecord()
                .setResourceDefinitionId(resId)
                .setResource(xml));
    realRepo.bpmnResourceRepository().save(defId, def);
  }

  private static byte[] minimalBpmn(final String processId) {
    final var model =
        com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn.createExecutableProcess(processId)
            .startEvent()
            .endEvent()
            .done();
    return com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn.convertToString(model)
        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
  }

  private void seedStartSubscriptions(
      final long defId, final String defKey, final long mId, final long sId) {
    realRepo
        .messageEventRepository()
        .save(
            mId,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(mId)
                .setMessageName("startMsg")
                .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
                .setProcessDefinitionId(defId)
                .setProcessDefinitionKey(defKey)
                .setActivityDefinitionKey("ms1")
                .setTenantId("t1"));
    realRepo
        .signalEventRepository()
        .save(
            sId,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(sId)
                .setSignalName("startSig")
                .setSignalType(SignalSubscriptionType.PROCESS_START_EVENT)
                .setProcessDefinitionId(defId)
                .setProcessDefinitionKey(defKey)
                .setActivityDefinitionKey("ss1")
                .setTenantId("t1"));
  }

  private void seedStartTimer(final long timerId, final long defId, final String defKey) {
    realRepo
        .timerEventRepository()
        .save(
            timerId,
            new TimerEventRecord()
                .setTimerId(timerId)
                .setTimerElementType(TimerElementType.PROCESS_START_EVENT)
                .setTimerType("DURATION")
                .setTimerContent("PT1M")
                .setDueDate(9999L)
                .setStartTime(1000L)
                .setState(TimerState.CREATED)
                .setProcessDefinitionId(defId)
                .setProcessDefinitionKey(defKey)
                .setActivityDefinitionKey("ts1")
                .setTenantId("t1"));
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> mockLogRecord(
      final long key, final T value) {
    final BusinessLogRecord<T> logRecord = mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(key);
    when(logRecord.getRequestId()).thenReturn(REQ_ID);
    when(logRecord.getValue()).thenReturn(value);
    return logRecord;
  }
}
