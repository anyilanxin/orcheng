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
package com.anyilanxin.orcheng.engine.bpmn;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.ActorSchedulingService;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLog;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryAppliers;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.RepositoryTransaction;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.TransactionOperation;
import com.anyilanxin.orcheng.store.business.modules.position.MutableProcessedPositionRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.time.InstantSource;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 验证 tryAppend 成功后本地 RocksDB commit 失败时立即 fail-stop，防止主从状态分叉（ENG-P0-28）。 */
class EngineProcessServiceFailStopTest {

  @Test
  void commitFailureAfterAppendFailsActorWithoutRollbackOrResponse() throws Exception {
    final var repoFactory = mock(BusinessRepositoryFactory.class);
    final var repo = mock(BusinessRepository.class);
    final var txCtx = mock(TransactionContext.class);
    final var tx = mock(RepositoryTransaction.class);
    when(repoFactory.create()).thenReturn(repo);
    when(repo.getContext()).thenReturn(txCtx);
    when(repo.getAppliers()).thenReturn(mock(BusinessRepositoryAppliers.class));
    when(txCtx.getCurrentTransaction()).thenReturn(tx);
    doAnswer(
            inv -> {
              ((TransactionOperation) inv.getArgument(0)).run();
              return null;
            })
        .when(tx)
        .run(any(TransactionOperation.class));
    doThrow(new IllegalStateException("rocksdb commit failed")).when(tx).commit();

    final var shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    final var log = mock(EventLog.class);

    final var engine =
        new EngineProcessService(
            mock(JobDeliveryPort.class),
            null,
            log,
            repoFactory,
            mock(CommandApiHandle.class),
            shards,
            mock(InterPartitionCommandSender.class),
            new SimpleMeterRegistry(),
            TimerClock.passthrough(InstantSource.system()),
            mock(ActorSchedulingService.class));

    final var logWriter = mock(EventLogWriter.class);
    when(logWriter.tryAppend(any(WriteContext.class), anyList(), org.mockito.ArgumentMatchers.anyLong()))
        .thenReturn(new AppendResult.Appended(1L, 1L));
    final var eventWriter = mock(com.anyilanxin.orcheng.engine.bpmn.LogEventWriter.class);
    final var behaviors = mock(Behavior.class);
    final var varBehavior = mock(VariableBehavior.class);
    when(eventWriter.behavior()).thenReturn(behaviors);
    when(behaviors.variableBehavior()).thenReturn(varBehavior);
    final var collect = mock(BatchProcessingCollect.class);
    when(collect.hasNext()).thenReturn(true, false);
    when(collect.waitWrite()).thenReturn(List.of(mock(AppendEntry.class)));
    final var actorControl = mock(ActorControl.class);

    setField(engine, "logStreamWriter", logWriter);
    setField(engine, "logEventWriter", eventWriter);
    setField(engine, "bpmnEngine", mock(BpmnEngine.class));
    setField(engine, "processingCollect", collect);
    setField(engine, "mutableProcessedPosition", mock(MutableProcessedPositionRepository.class));
    setField(engine, "processPosition", 5L);
    setActorField(engine, actorControl);

    final Field metaField = EngineProcessService.class.getDeclaredField("metadata");
    metaField.setAccessible(true);
    final RecordMetadata meta = (RecordMetadata) metaField.get(engine);
    meta.reset();
    meta.recordType(RecordType.COMMAND)
        .valueType(JobLifeCycle.CREATING.getValueType())
        .valueLifeCycle(JobLifeCycle.CREATING)
        .requestId(42L);

    engine.processEvent(mock(LoggedEntry.class));

    verify(tx, never()).rollback();
    verify(collect, never()).sendResponse();
    verify(actorControl).fail(any(IllegalStateException.class));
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
