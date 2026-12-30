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

package com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl;

import com.anyilanxin.orcheng.engine.bpmn.InterPartitionCommandSender;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeSerialProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.serial.DistributeSerialRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.serial.DistributeSerialLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.ImmutableDistributeSerialRepository;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeSerialBehavior {
  private final LogEventWriter writer;
  private final InterPartitionCommandSender commandSender;
  private final ImmutableDistributeSerialRepository distributeSerial;

  @SuppressWarnings("unchecked")
  private final RecordValueMapper<UnifiedRecordValue> valueMapper =
      DefaultRecordValueMapper.getInstance();

  public DistributeSerialBehavior(final LogEventWriter writer) {
    this.writer = writer;
    commandSender = writer.getCommandSender();
    final ImmutableBusinessRepository repository = writer.getRepository();
    distributeSerial = repository.distributeSerialRepository();
  }

  public void addDistributeSerial(
      final LogEventDistributeSerialProcessor serialProcessor,
      final long distributeRecordId,
      final boolean needDistributeAckConfirm,
      final boolean needDistributeCompleteConfirm,
      final long requestId,
      final UnifiedRecordValue recordValue) {
    final RecordMetadata metadata = new RecordMetadata();
    metadata
        .valueLifeCycle(DistributeSerialLifeCycle.CREATE_DISTRIBUTE)
        .recordType(RecordType.COMMAND)
        .valueType(ValueType.DISTRIBUTE_SERIAL)
        .recordVersion(1)
        .brokerVersion(LogEventWriter.BROKER_VERSION)
        .batchOperationReference(-1)
        .operationReference(-1)
        .requestId(requestId);
    final DistributeSerialRecord distributeRecord = new DistributeSerialRecord();
    distributeRecord.setDistributeRecordValueType(
        serialProcessor.processRecordDistributeLifeCycle().getValueType());
    distributeRecord.setDistributeRecordLifeCycle(
        serialProcessor.processRecordDistributeLifeCycle());
    distributeRecord.setDistributeRecordAckConfirmLifeCycle(
        serialProcessor.processRecordDistributeAckConfirmLifeCycle());
    distributeRecord.setNeedDistributeAckConfirm(needDistributeAckConfirm);
    distributeRecord.setDistributeRecordCompleteConfirmLifeCycle(
        serialProcessor.processRecordDistributeCompleteConfirmLifeCycle());
    distributeRecord.setNeedDistributeCompleteConfirm(needDistributeCompleteConfirm);
    distributeRecord.setDistributeRecordId(distributeRecordId);
    distributeRecord.setDistributeRecord(recordValue);
    writer.addCommandWrite(distributeRecord, metadata);
  }

  public <T extends UnifiedRecordValue> void distributeSerialOkAck(
      final LogEventDistributeSerialProcessor processor,
      final BusinessLogRecord<T> record,
      final UnifiedRecordValue recordValue) {
    final long operationReference = record.getOperationReferenceKey();
    final int shardId = Protocol.decodeShardId(operationReference);
    final DistributeSerialRecord distributeRecord = new DistributeSerialRecord();
    distributeRecord.setDistributeRecordValueType(
        processor.processRecordDistributeLifeCycle().getValueType());
    distributeRecord.setDistributeRecordLifeCycle(processor.processRecordDistributeLifeCycle());
    distributeRecord.setDistributeRecordAckConfirmLifeCycle(
        processor.processRecordDistributeAckConfirmLifeCycle());
    distributeRecord.setDistributeRecordCompleteConfirmLifeCycle(
        processor.processRecordDistributeCompleteConfirmLifeCycle());
    distributeRecord.setDistributeRecordId(record.getKey());
    distributeRecord.setDistributeId(operationReference);
    // 摘除编号与索引列族的计账体系一致：目标列表存分区 id，ACK 必须回填分区 id（ getShardId 是
    // resource 编号，两个体系错位会让 ackDistribute 永远摘不掉目标）
    distributeRecord.setCurrentDistributeShardId(writer.getPartitionId());
    distributeRecord.setDistributeAckRecord(recordValue);
    distributeRecord.setDistributeAckSuccess(true);
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              shardId,
              DistributeSerialLifeCycle.DISTRIBUTE_ACK,
              operationReference,
              distributeRecord);
          return true;
        });
  }

  public <T extends UnifiedRecordValue> void distributeSerialFailAck(
      final LogEventDistributeSerialProcessor processor, final BusinessLogRecord<T> record) {
    final long operationReference = record.getOperationReferenceKey();
    final int shardId = Protocol.decodeShardId(operationReference);
    final DistributeSerialRecord distributeRecord = new DistributeSerialRecord();
    distributeRecord.setDistributeRecordValueType(
        processor.processRecordDistributeLifeCycle().getValueType());
    distributeRecord.setDistributeRecordLifeCycle(processor.processRecordDistributeLifeCycle());
    distributeRecord.setDistributeRecordAckConfirmLifeCycle(
        processor.processRecordDistributeAckConfirmLifeCycle());
    distributeRecord.setDistributeRecordCompleteConfirmLifeCycle(
        processor.processRecordDistributeCompleteConfirmLifeCycle());
    distributeRecord.setDistributeRecordId(record.getKey());
    distributeRecord.setDistributeId(operationReference);
    // 同 distributeSerialOkAck：摘除编号与计账体系（分区 id）保持一致
    distributeRecord.setCurrentDistributeShardId(writer.getPartitionId());
    distributeRecord.setDistributeAckSuccess(false);
    writer.addSideEffect(
        () -> {
          commandSender.sendCommand(
              shardId,
              DistributeSerialLifeCycle.DISTRIBUTE_ACK,
              operationReference,
              distributeRecord);
          return true;
        });
  }

  public void distributeSerial(final DistributeSerialRecord record, final int partitionId) {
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

  public <T extends UnifiedRecordValue> void distributeSerialConfirmResult(
      final BusinessLogRecord<T> record, final DistributeSerialLifeCycle lifeCycle) {
    final long operationReferenceKey = record.getOperationReferenceKey();
    final DistributeSerialRecord distribute = distributeSerial.getDistribute(operationReferenceKey);
    writer.addCommand(operationReferenceKey, lifeCycle, -1, distribute);
  }
}
