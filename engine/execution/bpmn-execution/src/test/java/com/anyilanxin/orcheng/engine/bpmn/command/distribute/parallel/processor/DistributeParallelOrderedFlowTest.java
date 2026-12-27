/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.processor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessors;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** 有序全局分发处理器测试：连续序命中、重复送达幂等 ACK、空洞主动补拉、受管分区合集与 distSeq 分配。 */
class DistributeParallelOrderedFlowTest {
  private LogEventWriter writer;
  private ImmutableDistributeParallelRepository distributeRepo;
  private DistributeParallelBehavior distributeBehavior;
  private LogEventProcessors processors;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    distributeRepo = mock(ImmutableDistributeParallelRepository.class);
    final Behavior behavior = mock(Behavior.class);
    distributeBehavior = mock(DistributeParallelBehavior.class);
    processors = mock(LogEventProcessors.class);
    when(writer.getRepository().distributeParallelRepository()).thenReturn(distributeRepo);
    when(writer.behavior()).thenReturn(behavior);
    when(behavior.distributeParallelBehavior()).thenReturn(distributeBehavior);
    when(writer.getProcessors()).thenReturn(processors);
    when(writer.getPartitionId()).thenReturn(2);
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(distributeBehavior)
        .runWithoutAutoAck(any(Runnable.class));
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  void shouldApplyStrictlyConsecutiveSeqAndAdvanceWatermarkAtomically() {
    when(distributeRepo.getLastAppliedDistSeq()).thenReturn(1L);
    final LogEventDistributeProcessor inner = mock(LogEventDistributeProcessor.class);
    when(processors.getProcessor(DeploymentLifeCycle.CREATE_DISTRIBUTE)).thenReturn(inner);

    final var processor = new DistributeParallelApplyProcessor(writer);
    final var envelope = applyRecord(200L, 2L, true);
    processor.processRecord(wrap(envelope));

    verify(inner).processRecordDistribute(any());
    verify(writer)
        .addEvent(
            eq(200L), eq(DistributeParallelLifeCycle.WATERMARK_ADVANCED), anyLong(), eq(envelope));
    verify(distributeBehavior).distributeParallelAckWithSeq(envelope);
    verify(distributeBehavior, never()).sendSyncCheck(eq(2), anyLong());
  }

  @Test
  @SuppressWarnings("rawtypes")
  void shouldAckDuplicateSeqIdempotentlyWithoutReapplying() {
    when(distributeRepo.getLastAppliedDistSeq()).thenReturn(2L);
    final LogEventDistributeProcessor inner = mock(LogEventDistributeProcessor.class);
    when(processors.getProcessor(DeploymentLifeCycle.CREATE_DISTRIBUTE)).thenReturn(inner);

    final var processor = new DistributeParallelApplyProcessor(writer);
    final var duplicate = applyRecord(200L, 2L, false);
    processor.processRecord(wrap(duplicate));

    verify(inner, never()).processRecordDistribute(any());
    verify(writer, never())
        .addEvent(anyLong(), eq(DistributeParallelLifeCycle.WATERMARK_ADVANCED), anyLong(), any());
    verify(distributeBehavior).distributeParallelAckWithSeq(duplicate);
  }

  @Test
  @SuppressWarnings("rawtypes")
  void shouldRejectOutOfOrderGapAndTriggerSyncCheck() {
    when(distributeRepo.getLastAppliedDistSeq()).thenReturn(1L);
    final LogEventDistributeProcessor inner = mock(LogEventDistributeProcessor.class);
    when(processors.getProcessor(DeploymentLifeCycle.CREATE_DISTRIBUTE)).thenReturn(inner);

    final var processor = new DistributeParallelApplyProcessor(writer);
    final var gap = applyRecord(203L, 3L, false);
    processor.processRecord(wrap(gap));

    verify(inner, never()).processRecordDistribute(any());
    verify(distributeBehavior, never()).distributeParallelAckWithSeq(any());
    verify(distributeBehavior).sendSyncCheck(2, 1L);
  }

  @Test
  void shouldUseOnlyAuthoritativeManagedPartitionsAndAssignNextDistSeq() {
    when(writer.getPartitionId()).thenReturn(1);
    when(writer.nextShardKey()).thenReturn(500L);
    when(writer.millis()).thenReturn(1234L);
    when(distributeRepo.getLatestDistSeq()).thenReturn(4L);
    // 分区 3 短暂离线但在权威受管台账内必须记账；分区 4 虽在 SWIM 在线视图内但未经调度中心登记，严禁混入
    when(distributeRepo.getManagedPartitionIds()).thenReturn(List.of(2, 3));
    final IntHashSet active = new IntHashSet();
    active.add(1);
    active.add(2);
    active.add(4);
    when(writer.getActivityPartitionIds()).thenReturn(active);

    final var processor = new DistributeParallelCreateProcessor(writer);
    final var cmd = new DistributeParallelRecord().setDistributeRecordId(99L);
    processor.processRecord(wrap(cmd));

    final ArgumentCaptor<DistributeParallelRecord> captor =
        ArgumentCaptor.forClass(DistributeParallelRecord.class);
    verify(writer)
        .addEvent(
            eq(500L), eq(DistributeParallelLifeCycle.CREATE_DISTRIBUTED), anyLong(), captor.capture());
    assertEquals(5L, captor.getValue().getDistSeq());
    assertEquals(List.of(2, 3), captor.getValue().getDistributeIndex());
  }

  @Test
  void shouldIgnoreSyncCheckFromUnmanagedOrRemovedPartition() {
    when(writer.getPartitionId()).thenReturn(1);
    when(distributeRepo.getLatestDistSeq()).thenReturn(3L);
    when(distributeRepo.getManagedPartition(5)).thenReturn(null);

    final var processor = new DistributeParallelPartitionSyncCheckProcessor(writer);
    final var zombie =
        new DistributeParallelRecord().setSyncPartitionId(5).setLastAppliedDistSeq(1L);
    processor.processRecord(wrap(zombie));

    // 防僵尸复活：不得写入 PARTITION_SCALED_UP，不得推送队列，不得回发 PARTITION_SYNC_READY
    verify(writer, never())
        .addEvent(anyLong(), eq(DistributeParallelLifeCycle.PARTITION_SCALED_UP), anyLong(), any());
    verify(distributeBehavior, never()).pushQueueHead(eq(5), any(), eq(true));
    verify(distributeBehavior, never()).pushQueueHead(eq(5), any(), eq(false));
    verify(distributeBehavior, never()).sendSyncReady(eq(5), anyLong());
  }

  @Test
  void shouldRegisterAuthoritativePartitionsAndPushQueueHeadWhenOnline() {
    when(writer.getPartitionId()).thenReturn(1);
    final IntHashSet active = new IntHashSet();
    active.add(1);
    active.add(2);
    when(writer.getActivityPartitionIds()).thenReturn(active);
    when(distributeRepo.getPartitionQueueHead(2))
        .thenReturn(new ImmutableDistributeParallelRepository.QueueHead(2, 1L, 888L, true));
    final var logEntry = applyRecord(888L, 1L, true);
    when(distributeRepo.getLogEntry(1L)).thenReturn(logEntry);

    final var processor = new DistributeParallelPartitionRegisterProcessor(writer);
    final var cmd =
        new DistributeParallelRecord().setDistributeId(42L).setDistributeIndex(List.of(1, 2, 5));
    processor.processRecord(wrap(cmd));

    final ArgumentCaptor<DistributeParallelRecord> captor =
        ArgumentCaptor.forClass(DistributeParallelRecord.class);
    verify(writer)
        .addEvent(
            eq(42L),
            eq(DistributeParallelLifeCycle.PARTITION_REGISTERED),
            anyLong(),
            captor.capture());
    assertEquals(List.of(2, 5), captor.getValue().getDistributeIndex());
    // P2 在线且有队首立即推送；P5 离线跳过推送保持记账
    verify(distributeBehavior).pushQueueHead(2, logEntry, true);
    verify(distributeBehavior, never()).pushQueueHead(eq(5), any(), eq(true));
    verify(writer).addSideEffect(any());
  }

  @Test
  void shouldNotRollbackAckedSeqOnStaleSyncCheckAndSendSyncReady() {
    when(writer.getPartitionId()).thenReturn(1);
    when(distributeRepo.getLatestDistSeq()).thenReturn(2L);
    when(distributeRepo.getManagedPartition(2))
        .thenReturn(new ImmutableDistributeParallelRepository.ManagedPartitionState(2, 2L, false));
    when(distributeRepo.getPartitionQueueHead(2)).thenReturn(null);

    final var processor = new DistributeParallelPartitionSyncCheckProcessor(writer);
    final var stale =
        new DistributeParallelRecord().setSyncPartitionId(2).setLastAppliedDistSeq(0L);
    processor.processRecord(wrap(stale));

    // 迟到旧 SYNC_CHECK(localWm=0) 绝不触发 PARTITION_SCALED_UP 回滚，而是直接回告 SYNC_READY(2)
    verify(writer, never())
        .addEvent(anyLong(), eq(DistributeParallelLifeCycle.PARTITION_SCALED_UP), anyLong(), any());
    verify(distributeBehavior).sendSyncReady(2, 2L);
  }

  @Test
  void shouldEmitMinimalRetryCommandWithoutReadingOrCopyingLogPayload() {
    final var head =
        new ImmutableDistributeParallelRepository.QueueHead(2, 5L, 777L, true);
    when(distributeRepo.getAllPartitionQueueHeads()).thenReturn(List.of(head));
    final var collector =
        mock(com.anyilanxin.orcheng.actor.scheduling.CommandCollector.class);
    when(collector.build())
        .thenReturn(mock(com.anyilanxin.orcheng.actor.scheduling.CommandBatch.class));

    final var checker =
        new com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel
            .DistributeParallelChecker(distributeRepo);
    final var scheduler =
        mock(com.anyilanxin.orcheng.actor.scheduling.TimerScheduler.class);
    final var jobCaptor =
        ArgumentCaptor.forClass(com.anyilanxin.orcheng.actor.scheduling.TimerJob.class);
    checker.onRecovered(
        new com.anyilanxin.orcheng.actor.scheduling.SchedulerContext<>(scheduler, 1, null));
    verify(scheduler, org.mockito.Mockito.atLeastOnce())
        .scheduleEvery(any(), jobCaptor.capture());

    // 第一个周期任务为 RetryDistribution
    jobCaptor.getAllValues().getFirst().run(collector);

    final var cmdCaptor = ArgumentCaptor.forClass(DistributeParallelRecord.class);
    verify(collector)
        .appendCommand(
            eq(777L), eq(DistributeParallelLifeCycle.DISTRIBUTE_START), cmdCaptor.capture());
    verify(distributeRepo, never()).getLogEntry(anyLong());
    assertEquals(2, cmdCaptor.getValue().getCurrentDistributeIndex());
    assertEquals(5L, cmdCaptor.getValue().getDistSeq());
    assertEquals(true, cmdCaptor.getValue().isCatchUpOnly());
    assertEquals(null, cmdCaptor.getValue().getDistributeRecord());
  }

  private DistributeParallelRecord applyRecord(
      final long distributeId, final long distSeq, final boolean catchUpOnly) {
    return new DistributeParallelRecord()
        .setDistributeId(distributeId)
        .setDistSeq(distSeq)
        .setCatchUpOnly(catchUpOnly)
        .setDistributeRecordId(distributeId + 10)
        .setDistributeRecordValueType(ValueType.DEPLOYMENT)
        .setDistributeRecordLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE)
        .setDistributeRecord(new DeploymentRecord().setDeploymentId(distributeId + 10));
  }

  private BusinessLogRecord<DistributeParallelRecord> wrap(final DistributeParallelRecord value) {
    final RecordMetadata meta =
        new RecordMetadata()
            .recordType(RecordType.COMMAND)
            .valueType(ValueType.DISTRIBUTE_PARALLEL)
            .requestId(77L);
    return new BusinessLogRecord<>() {
      @Override
      public long getKey() {
        return value.getDistributeId();
      }

      @Override
      public long getOperationReferenceKey() {
        return value.getDistributeId();
      }

      @Override
      public long getBatchOperationReferenceKey() {
        return -1L;
      }

      @Override
      public DistributeParallelRecord getValue() {
        return value;
      }

      @Override
      public RecordMetadata getMetadata() {
        return meta;
      }

      @Override
      public long getRequestId() {
        return 77L;
      }

      @Override
      public int getLength() {
        return value.getLength();
      }

      @Override
      public long getPosition() {
        return 1L;
      }

      @Override
      public long getSourceRecordPosition() {
        return -1L;
      }

      @Override
      public long getTimestamp() {
        return 1234L;
      }

      @Override
      public com.anyilanxin.orcheng.protocol.business.ValueLifeCycle getValueState() {
        return meta.getLifeCycle();
      }

      @Override
      public RecordType getRecordType() {
        return RecordType.COMMAND;
      }

      @Override
      public ValueType getValueType() {
        return ValueType.DISTRIBUTE_PARALLEL;
      }

      @Override
      public String getRejectionType() {
        return meta.getRejectionType().name();
      }

      @Override
      public String getRejectionReason() {
        return meta.getRejectionReason();
      }

      @Override
      public int getShardId() {
        return 2;
      }

      @Override
      public String getAuthorizationMetadata() {
        return "";
      }

      @Override
      public String getBrokerVersion() {
        return "";
      }

      @Override
      public int getRecordVersion() {
        return meta.getRecordVersion();
      }
    };
  }
}
