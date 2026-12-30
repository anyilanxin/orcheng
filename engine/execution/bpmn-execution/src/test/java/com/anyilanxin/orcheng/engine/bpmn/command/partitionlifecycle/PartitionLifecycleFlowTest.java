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
package com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.processor.DistributeParallelAckProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.processor.PartitionRegisterProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.processor.PartitionScaleUpProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.partitionlifecycle.processor.PartitionSyncCheckProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.ManagedPartitionState;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository.QueueHead;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** 分区生命周期独立命令域单元测试：精简 Record 往返、裁低归零推进、awaitingScaleUp 防提前开闸、防僵尸复活与对账推队。 */
class PartitionLifecycleFlowTest {
  private LogEventWriter writer;
  private ImmutableDistributeParallelRepository distributeRepo;
  private DistributeParallelBehavior distributeBehavior;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    distributeRepo = mock(ImmutableDistributeParallelRepository.class);
    final Behavior behavior = mock(Behavior.class);
    distributeBehavior = mock(DistributeParallelBehavior.class);
    when(writer.getRepository().distributeParallelRepository()).thenReturn(distributeRepo);
    when(writer.behavior()).thenReturn(behavior);
    when(behavior.distributeParallelBehavior()).thenReturn(distributeBehavior);
    when(writer.getPartitionId()).thenReturn(1);
  }

  @Test
  void shouldRoundTripMinimalPartitionLifecycleRecord() {
    final var mapper = DefaultRecordValueMapper.getInstance();
    final var register =
        new PartitionLifecycleRecord()
            .setPartitionIds(List.of(4, 2, 3))
            .setScaleUpPreRegister(true)
            .setLifeCycle(PartitionLifecycleLifeCycle.PARTITION_REGISTER);
    final var copiedRegister =
        (PartitionLifecycleRecord)
            mapper.copyValue(PartitionLifecycleLifeCycle.PARTITION_REGISTER, register);
    assertEquals(List.of(2, 3, 4), copiedRegister.getPartitionIds());
    assertTrue(copiedRegister.isScaleUpPreRegister());
    assertEquals(PartitionLifecycleLifeCycle.PARTITION_REGISTER, copiedRegister.getLifeCycle());

    final var scaleUp =
        new PartitionLifecycleRecord().setPartitionId(3).setLastAppliedDistSeq(11L);
    final var copiedScaleUp =
        (PartitionLifecycleRecord)
            mapper.copyValue(PartitionLifecycleLifeCycle.PARTITION_SCALE_UP, scaleUp);
    assertEquals(3, copiedScaleUp.getPartitionId());
    assertEquals(11L, copiedScaleUp.getLastAppliedDistSeq());
  }

  @Test
  void shouldRegisterAuthoritativePartitionsAndPushQueueHeadWhenOnline() {
    final IntHashSet active = new IntHashSet();
    active.add(1);
    active.add(2);
    when(writer.getActivityPartitionIds()).thenReturn(active);
    when(distributeRepo.getPartitionQueueHead(2)).thenReturn(new QueueHead(2, 1L, 888L, true));
    final var logEntry = applyRecord(888L, 1L);
    when(distributeRepo.getLogEntry(1L)).thenReturn(logEntry);

    final var processor = new PartitionRegisterProcessor(writer);
    final var cmd = new PartitionLifecycleRecord().setPartitionIds(List.of(1, 2, 5));
    processor.processRecord(wrap(42L, cmd));

    final ArgumentCaptor<PartitionLifecycleRecord> captor =
        ArgumentCaptor.forClass(PartitionLifecycleRecord.class);
    verify(writer)
        .addEvent(
            eq(42L),
            eq(PartitionLifecycleLifeCycle.PARTITION_REGISTERED),
            anyLong(),
            captor.capture());
    assertEquals(List.of(2, 5), captor.getValue().getPartitionIds());
    verify(distributeBehavior).pushQueueHead(2, logEntry, true);
    verify(distributeBehavior, never()).pushQueueHead(eq(5), any(), eq(true));
    verify(writer).addSideEffect(any());
  }

  @Test
  void shouldAdvanceClearedBarriersOnScaleUpAndHandleCaughtUpAndLaggingCases() {
    // 情况 1：队空，裁低归零 701（有 followUp）与 702（无 followUp），触发安全 GC + SYNC_READY
    when(distributeRepo.getLatestDistSeq()).thenReturn(11L);
    when(distributeRepo.getManagedPartition(3))
        .thenReturn(new ManagedPartitionState(3, 0L, true, true));
    when(distributeRepo.findDistributionsBecomingEmptyOnPruneUpTo(3, 11L))
        .thenReturn(List.of(701L, 702L));
    when(distributeRepo.getDistribute(701L))
        .thenReturn(
            new DistributeParallelRecord()
                .setDistributeId(701L)
                .setDistributeRecordValueType(ValueType.DEPLOYMENT)
                .setDistributeRecordLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE)
                .setFollowUpLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE_AFTER)
                .setLifeCycle(DistributeParallelLifeCycle.CREATE_DISTRIBUTED));
    when(distributeRepo.getDistribute(702L))
        .thenReturn(
            new DistributeParallelRecord()
                .setDistributeId(702L)
                .setDistributeRecordValueType(ValueType.DEPLOYMENT)
                .setDistributeRecordLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE)
                .setHaveFollowUp(false)
                .setLifeCycle(DistributeParallelLifeCycle.CREATE_DISTRIBUTED));
    when(distributeRepo.getPartitionQueueHead(3)).thenReturn(null);

    final var processor = new PartitionScaleUpProcessor(writer);
    processor.processRecord(
        wrap(3L, new PartitionLifecycleRecord().setPartitionId(3).setLastAppliedDistSeq(11L)));

    verify(writer)
        .addEvent(
            eq(3L), eq(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP), anyLong(), any());
    verify(writer)
        .addCommand(eq(701L), eq(DistributeParallelLifeCycle.DISTRIBUTE_AFTER_START), anyLong(), any());
    verify(writer)
        .addCommand(eq(702L), eq(DistributeParallelLifeCycle.DISTRIBUTE_COMPLETE), anyLong(), any());
    verify(writer).triggerDistributeLogGc();
    verify(distributeBehavior).sendSyncReady(3, 11L);
    verify(writer).addSideEffect(any());

    // 情况 2：队非空，立即推送队首 seq=12
    final var log12 = applyRecord(812L, 12L);
    when(distributeRepo.getPartitionQueueHead(4)).thenReturn(new QueueHead(4, 12L, 812L, false));
    when(distributeRepo.getLogEntry(12L)).thenReturn(log12);
    processor.processRecord(
        wrap(4L, new PartitionLifecycleRecord().setPartitionId(4).setLastAppliedDistSeq(11L)));
    verify(distributeBehavior).pushQueueHead(4, log12, false);
  }

  @Test
  void shouldAdvanceMonotonicallyWhenEarlyAckPrecededScaleUp() {
    // JOIN 期间若已有提前到达的 ACK 推进 ackedDistSeq=14，PARTITION_SCALE_UP 携旧快照水位 S_snap=11 绝不回滚
    when(distributeRepo.getLatestDistSeq()).thenReturn(14L);
    when(distributeRepo.getManagedPartition(3))
        .thenReturn(new ManagedPartitionState(3, 14L, true, true));
    when(distributeRepo.getPartitionQueueHead(3)).thenReturn(null);

    final var processor = new PartitionScaleUpProcessor(writer);
    processor.processRecord(
        wrap(3L, new PartitionLifecycleRecord().setPartitionId(3).setLastAppliedDistSeq(11L)));

    final ArgumentCaptor<PartitionLifecycleRecord> captor =
        ArgumentCaptor.forClass(PartitionLifecycleRecord.class);
    verify(writer)
        .addEvent(
            eq(3L),
            eq(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP),
            anyLong(),
            captor.capture());
    assertEquals(14L, captor.getValue().getLastAppliedDistSeq());
    verify(distributeBehavior).sendSyncReady(3, 14L);
  }

  @Test
  void shouldIgnoreZombieAndDeferAwaitingScaleUpInSyncCheck() {
    when(distributeRepo.getLatestDistSeq()).thenReturn(3L);
    when(distributeRepo.getManagedPartition(5)).thenReturn(null);
    when(distributeRepo.getManagedPartition(3))
        .thenReturn(new ManagedPartitionState(3, 0L, true, true));

    final var processor = new PartitionSyncCheckProcessor(writer);
    processor.processRecord(
        wrap(5L, new PartitionLifecycleRecord().setPartitionId(5).setLastAppliedDistSeq(1L)));
    processor.processRecord(
        wrap(3L, new PartitionLifecycleRecord().setPartitionId(3).setLastAppliedDistSeq(3L)));

    verify(writer, never())
        .addEvent(anyLong(), eq(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP), anyLong(), any());
    verify(distributeBehavior, never()).sendSyncReady(eq(5), anyLong());
    verify(distributeBehavior, never()).sendSyncReady(eq(3), anyLong());
  }

  @Test
  void shouldNotRollbackAckedSeqOnStaleSyncCheckAndSendSyncReady() {
    when(distributeRepo.getLatestDistSeq()).thenReturn(2L);
    when(distributeRepo.getManagedPartition(2))
        .thenReturn(new ManagedPartitionState(2, 2L, false, false));
    when(distributeRepo.getPartitionQueueHead(2)).thenReturn(null);

    final var processor = new PartitionSyncCheckProcessor(writer);
    processor.processRecord(
        wrap(2L, new PartitionLifecycleRecord().setPartitionId(2).setLastAppliedDistSeq(0L)));

    verify(writer, never())
        .addEvent(anyLong(), eq(PartitionLifecycleLifeCycle.PARTITION_SCALED_UP), anyLong(), any());
    verify(distributeBehavior).sendSyncReady(2, 2L);
  }

  @Test
  void shouldNotSendSyncReadyFromAckWhileAwaitingScaleUp() {
    when(distributeRepo.hasQueueEntry(3, 2L)).thenReturn(true);
    when(distributeRepo.getDistribute(202L)).thenReturn(null);
    when(distributeRepo.getLatestDistSeq()).thenReturn(2L);
    when(distributeRepo.getPartitionQueueHead(3)).thenReturn(null);
    when(distributeRepo.getManagedPartition(3))
        .thenReturn(new ManagedPartitionState(3, 2L, true, true));

    final var ackProcessor = new DistributeParallelAckProcessor(writer);
    final var ackCmd =
        new DistributeParallelRecord()
            .setDistributeId(202L)
            .setCurrentDistributeIndex(3)
            .setDistSeq(2L)
            .setCatchUpOnly(false);
    final RecordMetadata meta =
        new RecordMetadata()
            .recordType(RecordType.COMMAND)
            .valueType(ValueType.DISTRIBUTE_PARALLEL)
            .requestId(99L);
    ackProcessor.processRecord(wrapDist(202L, ackCmd, meta));

    verify(distributeBehavior, never()).sendSyncReady(eq(3), anyLong());
  }

  private DistributeParallelRecord applyRecord(final long distributeId, final long distSeq) {
    return new DistributeParallelRecord()
        .setDistributeId(distributeId)
        .setDistSeq(distSeq)
        .setDistributeRecordId(distributeId + 10)
        .setDistributeRecordValueType(ValueType.DEPLOYMENT)
        .setDistributeRecordLifeCycle(DeploymentLifeCycle.CREATE_DISTRIBUTE)
        .setDistributeRecord(new DeploymentRecord().setDeploymentId(distributeId + 10));
  }

  private BusinessLogRecord<PartitionLifecycleRecord> wrap(
      final long key, final PartitionLifecycleRecord value) {
    final RecordMetadata meta =
        new RecordMetadata()
            .recordType(RecordType.COMMAND)
            .valueType(ValueType.PARTITION_LIFECYCLE)
            .requestId(77L);
    return new BusinessLogRecord<>() {
      @Override
      public long getKey() {
        return key;
      }

      @Override
      public long getOperationReferenceKey() {
        return -1L;
      }

      @Override
      public long getBatchOperationReferenceKey() {
        return -1L;
      }

      @Override
      public PartitionLifecycleRecord getValue() {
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
        return ValueType.PARTITION_LIFECYCLE;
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
        return 1;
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

  private BusinessLogRecord<DistributeParallelRecord> wrapDist(
      final long key, final DistributeParallelRecord value, final RecordMetadata meta) {
    return new BusinessLogRecord<>() {
      @Override
      public long getKey() {
        return key;
      }

      @Override
      public long getOperationReferenceKey() {
        return key;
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
        return meta.getRequestId();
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
        return 1;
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
