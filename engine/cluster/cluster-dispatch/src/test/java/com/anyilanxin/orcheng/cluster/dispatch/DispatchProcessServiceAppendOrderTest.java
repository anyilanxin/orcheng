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
package com.anyilanxin.orcheng.cluster.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.ActorSchedulingService;
import com.anyilanxin.orcheng.broker.client.admin.commandapi.AdminCommandApiHandle;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseWriter;
import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterCommunicationService;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingService;
import com.anyilanxin.orcheng.cluster.config.ClusterMetaStore;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.execution.processor.BusinessDispatchExecutionExecutingProcessor;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLog;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.protocol.admin.impl.AdminRecordMetadata;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.RecordType;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.node.NodeOrdinalMetaLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.admin.AdminStoreAppliers;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.delayed.DelayedStore;
import com.anyilanxin.orcheng.store.admin.modules.key.KeyStore;
import com.anyilanxin.orcheng.store.admin.modules.position.PositionStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.InstantSource;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

/** 验证 DispatchProcessService.processEvent 强校验 tryAppend 并延迟响应/副作用至 commit 后（ENG-P0-08）。 */
class DispatchProcessServiceAppendOrderTest {

  @Test
  void rejectedTryAppendRollsBackAndNeverFlushesSideEffects() throws Exception {
    final var store = mock(SqliteAdminStore.class);
    final var writer = mock(EventLogWriter.class);
    final var engine = mock(ClusterDispatchEngine.class);
    final var collect = mock(BatchProcessingCollect.class);
    final var sideEffect = mock(SideEffectProducer.class);
    final var positionStore = mock(PositionStore.class);
    final var actorControl = mock(ActorControl.class);

    when(store.getAppliers()).thenReturn(mock(AdminStoreAppliers.class));
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(store)
        .runInTransaction(any(Runnable.class));

    when(collect.hasNext()).thenReturn(true, false);
    when(collect.processSize()).thenReturn(0);
    when(collect.stateSize()).thenReturn(0);
    when(collect.waitWrite()).thenReturn(List.of(mock(AppendEntry.class)));
    when(collect.sideEffect()).thenReturn(List.of(sideEffect));
    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenReturn(new AppendResult.Rejected(AppendResult.RejectionReason.STORAGE_FAILURE));

    final var service = newService(store);
    setField(service, "logStreamWriter", writer);
    setField(service, "bpmnEngine", engine);
    setField(service, "processingCollect", collect);
    setField(service, "mutableRepositoryPosition", positionStore);
    setField(service, "processPosition", 10L);
    setActorField(service, actorControl);
    setMetadata(service, 99L);

    service.processEvent(mockEntry());

    verify(positionStore, never()).markAsProcessed(anyLong());
    verify(sideEffect, never()).flush();
    verify(collect).adErrorResponse(anyLong(), anyInt(), anyString());
    verify(actorControl, never()).fail(any());
  }

  @Test
  void postCommitSendsResponseAndSideEffectsOnlyAfterAppendAndCommit() throws Exception {
    final var store = mock(SqliteAdminStore.class);
    final var writer = mock(EventLogWriter.class);
    final var engine = mock(ClusterDispatchEngine.class);
    final var collect = mock(BatchProcessingCollect.class);
    final var sideEffect = mock(SideEffectProducer.class);
    final var positionStore = mock(PositionStore.class);

    when(store.getAppliers()).thenReturn(mock(AdminStoreAppliers.class));
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(store)
        .runInTransaction(any(Runnable.class));

    when(collect.hasNext()).thenReturn(true, false);
    when(collect.waitWrite()).thenReturn(List.of(mock(AppendEntry.class)));
    when(collect.sideEffect()).thenReturn(List.of(sideEffect));
    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenReturn(new AppendResult.Appended(1L, 1L));

    final var service = newService(store);
    setField(service, "logStreamWriter", writer);
    setField(service, "bpmnEngine", engine);
    setField(service, "processingCollect", collect);
    setField(service, "mutableRepositoryPosition", positionStore);
    setField(service, "processPosition", 10L);
    setMetadata(service, 100L);

    service.processEvent(mockEntry());

    final InOrder inOrder = Mockito.inOrder(writer, positionStore, collect, sideEffect);
    inOrder.verify(writer).tryAppend(any(WriteContext.class), anyList(), anyLong());
    inOrder.verify(positionStore).markAsProcessed(10L);
    inOrder.verify(collect).sendResponse();
    inOrder.verify(sideEffect).flush();
  }

  @Test
  void commitFailureAfterAppendFailsActorInsteadOfContinuing() throws Exception {
    final var store = mock(SqliteAdminStore.class);
    final var writer = mock(EventLogWriter.class);
    final var engine = mock(ClusterDispatchEngine.class);
    final var collect = mock(BatchProcessingCollect.class);
    final var positionStore = mock(PositionStore.class);
    final var actorControl = mock(ActorControl.class);

    when(store.getAppliers()).thenReturn(mock(AdminStoreAppliers.class));
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              throw new IllegalStateException("commit failed");
            })
        .when(store)
        .runInTransaction(any(Runnable.class));

    when(collect.hasNext()).thenReturn(true, false);
    when(collect.waitWrite()).thenReturn(List.of(mock(AppendEntry.class)));
    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenReturn(new AppendResult.Appended(1L, 1L));

    final var service = newService(store);
    setField(service, "logStreamWriter", writer);
    setField(service, "bpmnEngine", engine);
    setField(service, "processingCollect", collect);
    setField(service, "mutableRepositoryPosition", positionStore);
    setField(service, "processPosition", 10L);
    setActorField(service, actorControl);
    setMetadata(service, 101L);

    service.processEvent(mockEntry());

    verify(actorControl).fail(any(IllegalStateException.class));
    verify(collect, never()).sendResponse();
  }

  @Test
  void rejectedTryAppendNeverSendsDispatchOrAnnounces() throws Exception {
    final var store = mock(SqliteAdminStore.class);
    final var writer = mock(EventLogWriter.class);
    final var engine = mock(ClusterDispatchEngine.class);
    final var positionStore = mock(PositionStore.class);
    final var actorControl = mock(ActorControl.class);
    final var dispatchClient = mock(ClusterDispatchClient.class);
    final var broadcaster = mock(DispatchEventBroadcaster.class);
    final var commandApiHandle = mock(AdminCommandApiHandle.class);
    when(commandApiHandle.newResponse(any(), anyLong()))
        .thenReturn(mock(BrokerResponseWriter.class));
    when(store.getAppliers()).thenReturn(mock(AdminStoreAppliers.class));
    when(store.delayedRepository()).thenReturn(mock(DelayedStore.class));
    final var businessStore = mock(BusinessStore.class);
    when(businessStore.getDispatchPlan(77L))
        .thenReturn(
            new BusinessDispatchPlanRecord()
                .setDispatchPlanId(77L)
                .setDispatchState(DispatchPlanState.EXECUTED));
    when(businessStore.getDispatchPlanExecution(77L, 88L))
        .thenReturn(
            new BusinessDispatchPlanExecutionRecord()
                .setDispatchPlanId(77L)
                .setDispatchPlanExecutionId(88L)
                .setDispatchExecutionState(DispatchExecutionState.WAIT));
    when(store.businessRepository()).thenReturn(businessStore);
    final var keyStore = mock(KeyStore.class);
    when(keyStore.getAsLong()).thenReturn(100L);
    when(store.keyRepository()).thenReturn(keyStore);
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(store)
        .runInTransaction(any(Runnable.class));

    final var collect = new BatchProcessingCollect(commandApiHandle, store.getAppliers(), 1);
    final var collectSupplier = new ProcessingCollectSupplier();
    collectSupplier.setCollect(collect);
    final var logEventWriter =
        new LogEventWriter(
            store,
            com.anyilanxin.orcheng.actor.scheduling.TimerClock.passthrough(InstantSource.system()),
            store,
            collectSupplier,
            mock(RaftPartitionShards.class),
            new SimpleMeterRegistry(),
            mock(ClusterMetaStore.class),
            mock(ClusterMembershipService.class),
            dispatchClient,
            new BrokerCfg(),
            mock(ClusterTopologyService.class),
            broadcaster);
    final var processor = new BusinessDispatchExecutionExecutingProcessor(logEventWriter);

    final byte[] payload = "orig-plan-data".getBytes(StandardCharsets.UTF_8);
    final BusinessDispatchPlanExecutionRecord execRecord =
        new BusinessDispatchPlanExecutionRecord()
            .setDispatchPlanId(77L)
            .setDispatchPlanExecutionId(88L)
            .setPlanData(payload);
    final AdminLogRecord<BusinessDispatchPlanExecutionRecord> logRecord = mock(AdminLogRecord.class);
    when(logRecord.getValue()).thenReturn(execRecord);
    when(logRecord.getRequestId()).thenReturn(202L);

    doAnswer(
            inv -> {
              processor.processRecord(logRecord);
              logEventWriter.announceDispatch(DispatchEventBroadcaster.BUSINESS, 77L);
              return null;
            })
        .when(engine)
        .processEvent(any(), any());

    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenReturn(new AppendResult.Rejected(AppendResult.RejectionReason.STORAGE_FAILURE));

    final var service = newService(store);
    setField(service, "logStreamWriter", writer);
    setField(service, "bpmnEngine", engine);
    setField(service, "processingCollect", collect);
    setField(service, "mutableRepositoryPosition", positionStore);
    setField(service, "processPosition", 10L);
    setActorField(service, actorControl);
    setMetadata(service, 202L);

    service.processEvent(mockEntry());

    verify(dispatchClient, never()).send(any(PartitionExecutionRecordValue.class), any());
    verify(broadcaster, never()).announce(anyString(), anyLong());
  }

  @Test
  void postCommitSendsIsolatedSnapshotAfterOriginalRecordMutation() throws Exception {
    final var store = mock(SqliteAdminStore.class);
    final var writer = mock(EventLogWriter.class);
    final var engine = mock(ClusterDispatchEngine.class);
    final var positionStore = mock(PositionStore.class);
    final var dispatchClient = mock(ClusterDispatchClient.class);
    final var broadcaster = mock(DispatchEventBroadcaster.class);
    final var commandApiHandle = mock(AdminCommandApiHandle.class);
    when(store.getAppliers()).thenReturn(mock(AdminStoreAppliers.class));
    when(store.delayedRepository()).thenReturn(mock(DelayedStore.class));
    final var businessStore = mock(BusinessStore.class);
    when(businessStore.getDispatchPlan(77L))
        .thenReturn(
            new BusinessDispatchPlanRecord()
                .setDispatchPlanId(77L)
                .setDispatchState(DispatchPlanState.EXECUTED));
    when(businessStore.getDispatchPlanExecution(77L, 88L))
        .thenReturn(
            new BusinessDispatchPlanExecutionRecord()
                .setDispatchPlanId(77L)
                .setDispatchPlanExecutionId(88L)
                .setDispatchExecutionState(DispatchExecutionState.WAIT));
    when(store.businessRepository()).thenReturn(businessStore);
    final var keyStore = mock(KeyStore.class);
    when(keyStore.getAsLong()).thenReturn(100L);
    when(store.keyRepository()).thenReturn(keyStore);
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(store)
        .runInTransaction(any(Runnable.class));

    final var collect = new BatchProcessingCollect(commandApiHandle, store.getAppliers(), 1);
    final var collectSupplier = new ProcessingCollectSupplier();
    collectSupplier.setCollect(collect);
    final var logEventWriter =
        new LogEventWriter(
            store,
            com.anyilanxin.orcheng.actor.scheduling.TimerClock.passthrough(InstantSource.system()),
            store,
            collectSupplier,
            mock(RaftPartitionShards.class),
            new SimpleMeterRegistry(),
            mock(ClusterMetaStore.class),
            mock(ClusterMembershipService.class),
            dispatchClient,
            new BrokerCfg(),
            mock(ClusterTopologyService.class),
            broadcaster);
    final var processor = new BusinessDispatchExecutionExecutingProcessor(logEventWriter);

    final byte[] payload = "orig-plan-data".getBytes(StandardCharsets.UTF_8);
    final BusinessDispatchPlanExecutionRecord execRecord =
        new BusinessDispatchPlanExecutionRecord()
            .setDispatchPlanId(77L)
            .setDispatchPlanExecutionId(88L)
            .setPlanData(payload);
    final AdminLogRecord<BusinessDispatchPlanExecutionRecord> logRecord = mock(AdminLogRecord.class);
    when(logRecord.getValue()).thenReturn(execRecord);
    when(logRecord.getRequestId()).thenReturn(203L);

    doAnswer(
            inv -> {
              processor.processRecord(logRecord);
              // 模拟批内后续复用缓冲篡改原 Record 与字节数组
              payload[0] = 'X';
              execRecord.setDispatchPlanExecutionId(999L);
              logEventWriter.announceDispatch(DispatchEventBroadcaster.BUSINESS, 77L);
              return null;
            })
        .when(engine)
        .processEvent(any(), any());

    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenReturn(new AppendResult.Appended(1L, 1L));

    final var service = newService(store);
    setField(service, "logStreamWriter", writer);
    setField(service, "bpmnEngine", engine);
    setField(service, "processingCollect", collect);
    setField(service, "mutableRepositoryPosition", positionStore);
    setField(service, "processPosition", 10L);
    setMetadata(service, 203L);

    service.processEvent(mockEntry());

    final ArgumentCaptor<PartitionExecutionRecordValue> recordCaptor =
        ArgumentCaptor.forClass(PartitionExecutionRecordValue.class);
    final ArgumentCaptor<byte[]> bytesCaptor = ArgumentCaptor.forClass(byte[].class);
    final InOrder inOrder = Mockito.inOrder(writer, positionStore, dispatchClient, broadcaster);
    inOrder.verify(writer).tryAppend(any(WriteContext.class), anyList(), anyLong());
    inOrder.verify(positionStore).markAsProcessed(10L);
    inOrder.verify(dispatchClient, times(1)).send(recordCaptor.capture(), bytesCaptor.capture());
    inOrder.verify(broadcaster).announce(DispatchEventBroadcaster.BUSINESS, 77L);
    assertThat(recordCaptor.getValue().getDispatchPlanExecutionId()).isEqualTo(88L);
    assertThat(new String(bytesCaptor.getValue(), StandardCharsets.UTF_8))
        .isEqualTo("orig-plan-data");
  }

  private static DispatchProcessService newService(final SqliteAdminStore store) {
    final var log = mock(EventLog.class);
    final var pid = PartitionId.from("admin-raft", 1);
    final var shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(pid);
    return new DispatchProcessService(
        mock(ClusterMetaStore.class),
        log,
        store,
        mock(AdminCommandApiHandle.class),
        shards,
        pid,
        new SimpleMeterRegistry(),
        com.anyilanxin.orcheng.actor.scheduling.TimerClock.passthrough(InstantSource.system()),
        mock(ActorSchedulingService.class),
        mock(MessagingService.class),
        mock(ClusterMembershipService.class),
        mock(ClusterDispatchClient.class),
        new BrokerCfg(),
        mock(ClusterTopologyService.class),
        mock(ClusterCommunicationService.class));
  }

  private static LoggedEntry mockEntry() {
    final var entry = mock(LoggedEntry.class);
    doAnswer(
            inv -> {
              final UnifiedRecordValue target = inv.getArgument(0);
              assertThat(target).isNotNull();
              return null;
            })
        .when(entry)
        .readValue(any(UnifiedRecordValue.class));
    return entry;
  }

  private static void setMetadata(final DispatchProcessService service, final long requestId)
      throws Exception {
    final Field f = DispatchProcessService.class.getDeclaredField("metadata");
    f.setAccessible(true);
    final AdminRecordMetadata meta = (AdminRecordMetadata) f.get(service);
    meta.reset();
    meta.recordType(RecordType.COMMAND)
        .valueLifeCycle(NodeOrdinalMetaLifeCycle.CREATING)
        .requestId(requestId);
    assertThat(new NodeOrdinalMetaRecord()).isNotNull();
  }

  private static void setField(final Object target, final String name, final Object value)
      throws Exception {
    final Field f = target.getClass().getDeclaredField(name);
    f.setAccessible(true);
    f.set(target, value);
  }

  private static void setActorField(final Actor target, final ActorControl control)
      throws Exception {
    final Field f = Actor.class.getDeclaredField("actor");
    f.setAccessible(true);
    f.set(target, control);
  }
}
