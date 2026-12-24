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

package com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl;

import com.anyilanxin.orcheng.engine.bpmn.InterPartitionCommandSender;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelBehavior {
  private final LogEventWriter writer;
  private final InterPartitionCommandSender commandSender;

  @SuppressWarnings("unchecked")
  private final RecordValueMapper<UnifiedRecordValue> valueMapper =
      DefaultRecordValueMapper.getInstance();

  public DistributeParallelBehavior(final LogEventWriter writer) {
    this.writer = writer;
    commandSender = writer.getCommandSender();
  }

  public void addDistributeParallel(
      final long key,
      final ValueLifeCycle lifeCycle,
      final long requestId,
      final UnifiedRecordValue recordValue) {
    addDistributeParallel(key, lifeCycle, ValueLifeCycle.UNKNOWN, requestId, recordValue);
  }

  public void addDistributeParallel(
      final long key,
      final ValueLifeCycle lifeCycle,
      final ValueLifeCycle afterValueState,
      final long requestId,
      final UnifiedRecordValue recordValue) {
    final RecordMetadata metadata = new RecordMetadata();
    metadata
        .valueLifeCycle(DistributeParallelLifeCycle.CREATE_DISTRIBUTE)
        .recordType(RecordType.COMMAND)
        .valueType(ValueType.DISTRIBUTE_PARALLEL)
        .recordVersion(1)
        .brokerVersion(LogEventWriter.BROKER_VERSION)
        .batchOperationReference(-1)
        .operationReference(-1)
        .requestId(requestId);
    final DistributeParallelRecord distributeRecord = new DistributeParallelRecord();
    distributeRecord.setDistributeRecordValueType(lifeCycle.getValueType());
    distributeRecord.setDistributeRecordLifeCycle(lifeCycle);
    distributeRecord.setFollowUpLifeCycle(afterValueState);
    distributeRecord.setDistributeRecordId(key);
    distributeRecord.setDistributeRecord(recordValue);
    writer.addCommandWrite(distributeRecord, metadata);
  }

  public <T extends UnifiedRecordValue> void distributeParallelAck(
      final BusinessLogRecord<T> record) {
    final long operationReference = record.getOperationReferenceKey();
    final int shardId = Protocol.decodeShardId(operationReference);
    final DistributeParallelRecord distributeRecord = new DistributeParallelRecord();
    distributeRecord.setDistributeRecordLifeCycle(record.getValueState());
    distributeRecord.setDistributeRecordValueType(record.getValueType());
    distributeRecord.setDistributeRecordId(record.getKey());
    distributeRecord.setDistributeId(operationReference);
    // 摘除编号与索引列族的计账体系一致：目标列表存分区 id，ACK 必须回填分区 id（ getShardId 是
    // resource 编号，两个体系错位会让 ackDistribute 永远摘不掉目标）
    distributeRecord.setCurrentDistributeIndex(writer.getPartitionId());
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              shardId,
              DistributeParallelLifeCycle.DISTRIBUTE_ACK,
              operationReference,
              distributeRecord);
          return true;
        });
  }

  public <T extends UnifiedRecordValue> void distributeParallelAfterAck(
      final BusinessLogRecord<T> record) {
    final long operationReference = record.getOperationReferenceKey();
    final int shardId = Protocol.decodeShardId(operationReference);
    final DistributeParallelRecord distributeRecord = new DistributeParallelRecord();
    distributeRecord.setDistributeRecordLifeCycle(record.getValueState());
    distributeRecord.setDistributeRecordValueType(record.getValueType());
    distributeRecord.setDistributeRecordId(record.getKey());
    distributeRecord.setDistributeId(operationReference);
    // 同 distributeParallelAck：摘除编号与计账体系（分区 id）保持一致
    distributeRecord.setCurrentDistributeIndex(writer.getPartitionId());
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              shardId,
              DistributeParallelLifeCycle.DISTRIBUTE_AFTER_ACK,
              operationReference,
              distributeRecord);
          return true;
        });
  }

  public void distributeParallel(final DistributeParallelRecord record, final int partitionId) {
    final int partitionShardId = commandSender.getPartitionShardId(partitionId);
    final ValueLifeCycle lifeCycle = record.getDistributeRecordLifeCycle();
    final long distributeRecordId = record.getDistributeRecordId();
    final long distributeId = record.getDistributeId();
    final UnifiedRecordValue payload = record.getDistributeRecord();
    final UnifiedRecordValue snapshot =
        payload == null ? null : valueMapper.copyValue(lifeCycle, payload);
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              partitionShardId, lifeCycle, distributeRecordId, distributeId, snapshot);
          return true;
        });
  }

  public void distributeParallelAfter(
      final DistributeParallelRecord record, final int partitionId) {
    final int partitionShardId = commandSender.getPartitionShardId(partitionId);
    final ValueLifeCycle followUpLifeCycle = record.getFollowUpLifeCycle();
    final long distributeRecordId = record.getDistributeRecordId();
    final long distributeId = record.getDistributeId();
    final UnifiedRecordValue payload = record.getDistributeRecord();
    final UnifiedRecordValue snapshot =
        payload == null ? null : valueMapper.copyValue(followUpLifeCycle, payload);
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              partitionShardId, followUpLifeCycle, distributeRecordId, distributeId, snapshot);
          return true;
        });
  }
}
