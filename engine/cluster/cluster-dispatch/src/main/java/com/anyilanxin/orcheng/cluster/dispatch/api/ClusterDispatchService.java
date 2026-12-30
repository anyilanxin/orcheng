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
package com.anyilanxin.orcheng.cluster.dispatch.api;

import static com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter.BROKER_VERSION;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decodeNodeOrdinalApply;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decodePartitionExecutionAck;
import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.CLUSTER_DISPATCH_TOPIC_ACK;
import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.CLUSTER_NODE_SOURCE_TOPIC;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.raft.partition.PartitionMetadata;
import com.anyilanxin.orcheng.cluster.utils.net.Address;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.protocol.admin.AdminValueType;
import com.anyilanxin.orcheng.protocol.admin.impl.AdminRecordMetadata;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.RecordAppendEntryFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionExecutionAckRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalApplyRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalRecord;
import com.anyilanxin.orcheng.protocol.admin.record.CommandValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.RecordType;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.node.NodeOrdinalLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import org.slf4j.Logger;

/**
 * 集群调度服务：调度引擎对外暴露的 API 能力实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ClusterDispatchService {
  private final MessagingService messagingService;
  private final ConcurrencyControl concurrencyControl;
  private EventLogWriter logStreamWriter;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;
  private SqliteAdminStore repository;
  private AdminDomainStore repositoryAdmin;
  private BusinessStore repositoryBusiness;

  public ClusterDispatchService(
      final MessagingService messagingService, final ConcurrencyControl concurrencyControl) {
    this.messagingService = messagingService;
    this.concurrencyControl = concurrencyControl;
  }

  public ActorFuture<Void> start(
      final EventLogWriter logStreamWriter, final SqliteAdminStore store) {
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(
        () -> {
          this.logStreamWriter = logStreamWriter;
          final SqliteAdminStore repository = store;
          this.repository = repository;
          repositoryAdmin = repository.adminRepository();
          repositoryBusiness = repository.businessRepository();
          messagingService.registerHandler(
              CLUSTER_DISPATCH_TOPIC_ACK, this::handleDispatchAck, concurrencyControl);
          messagingService.registerHandler(
              CLUSTER_NODE_SOURCE_TOPIC, this::handleNodeOrdinal, concurrencyControl);
          future.complete(null);
        });
    return future;
  }

  public ActorFuture<Void> stop() {
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(
        () -> {
          messagingService.unregisterHandler(CLUSTER_DISPATCH_TOPIC_ACK);
          messagingService.unregisterHandler(CLUSTER_NODE_SOURCE_TOPIC);
          if (logStreamWriter != null) {
            logStreamWriter.close();
            logStreamWriter = null;
          }
          repository = null;
          repositoryAdmin = null;
          repositoryBusiness = null;
          future.complete(null);
        });
    return future;
  }

  private void handleDispatchAck(final Address address, final byte[] bytes) {
    if (repository == null || logStreamWriter == null) {
      LOGGER.debug("ClusterDispatchService 已停止，忽略迟到 ACK");
      return;
    }
    final PartitionExecutionAckRecord ackRecord = decodePartitionExecutionAck(bytes);
    if (ackRecord.isInProgress()) {
      if (ackRecord.getPartitionType() == PartitionType.ADMIN) {
        // 管理面无长时明细（冻结排干/数据传输只在业务面），进度续期仅观测
        LOGGER.debug(
            "Dispatch execution {} still in progress, remaining {}",
            ackRecord.getDispatchPlanExecutionId(),
            ackRecord.getRemaining());
        return;
      }
      // 长时明细（冻结排干/数据传输）的进度续期：不置终态，经 ACKNOWLEDGE 命令由处理器附着进度到明细记录
      final AppendResult progressResult = writeProgressCommand(ackRecord);
      if (progressResult instanceof final AppendResult.Rejected rejected) {
        logWriteFailure(ackRecord, rejected);
      }
      return;
    }
    final AppendResult result = writeCommand(ackRecord);
    if (result instanceof final AppendResult.Rejected rejected) {
      logWriteFailure(ackRecord, rejected);
    }
  }

  private void handleNodeOrdinal(final Address address, final byte[] bytes) {
    if (repository == null || logStreamWriter == null) {
      LOGGER.debug("ClusterDispatchService 已停止，忽略迟到 NODE_ORDINAL 申请");
      return;
    }
    final NodeOrdinalApplyRecord applyRecord = decodeNodeOrdinalApply(bytes);
    final AppendResult result = writeCommand(applyRecord);
    if (result instanceof final AppendResult.Rejected rejected) {
      logWriteFailure(applyRecord, rejected);
    }
  }

  private void logWriteFailure(
      final PartitionExecutionAckRecord ackRecord, final AppendResult.Rejected failure) {
    final AdminValueType valueType;
    final CommandValueLifeCycle lifeCycle;
    if (ackRecord.getPartitionType() == PartitionType.ADMIN) {
      valueType = AdminValueType.ADMIN_DISPATCH_EXECUTION;
      lifeCycle = AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE;
    } else {
      valueType = AdminValueType.BUSINESS_DISPATCH_EXECUTION;
      lifeCycle = BusinessDispatchPlanExecutionLifeCycle.ACKNOWLEDGE;
    }
    LOGGER.error(
        "Failed to write command {} {} from {} to logstream (error = {})",
        valueType,
        lifeCycle,
        ackRecord.executionMemberId(),
        failure);
  }

  private AppendResult writeCommand(final NodeOrdinalApplyRecord record) {
    final UnifiedRecordValue recordValue;
    final AdminRecordMetadata metadata =
        new AdminRecordMetadata()
            .recordType(RecordType.COMMAND)
            .recordVersion(1)
            .brokerVersion(BROKER_VERSION)
            .valueLifeCycle(NodeOrdinalLifeCycle.APPLYING)
            .valueType(AdminValueType.NODE_ORDINAL);

    final NodeOrdinalRecord recordMetadata = new NodeOrdinalRecord();
    recordMetadata.setMemberId(record.getMemberId());
    final AppendEntry appendEntry = RecordAppendEntryFactory.of(-1, metadata, recordMetadata);
    return logStreamWriter.tryAppend(WriteContext.INTER_PARTITION, appendEntry);
  }

  private void logWriteFailure(
      final NodeOrdinalApplyRecord applyRecord, final AppendResult.Rejected failure) {
    LOGGER.error(
        "Failed to write command {} {} from {} to logstream (error = {})",
        AdminValueType.NODE_ORDINAL,
        NodeOrdinalLifeCycle.APPLYING,
        applyRecord.getMemberId(),
        failure);
  }

  private AppendResult writeCommand(final PartitionExecutionAckRecord record) {
    final UnifiedRecordValue recordValue;
    final AdminRecordMetadata recordMetadata;
    if (record.getPartitionType() == PartitionType.ADMIN) {
      recordValue = repositoryAdmin.getDispatchPlanExecution(record.getDispatchPlanExecutionId());
      recordMetadata =
          new AdminRecordMetadata()
              .recordType(RecordType.COMMAND)
              .recordVersion(1)
              .brokerVersion(BROKER_VERSION)
              .valueLifeCycle(AdminDispatchPlanExecutionLifeCycle.ACKNOWLEDGE)
              .valueType(AdminValueType.ADMIN_DISPATCH_EXECUTION);
      // ack 的成败结果附着在命令值上传递，AcknowledgeProcessor 依据 dispatchExecutionState 分流
      if (recordValue instanceof final AdminDispatchPlanExecutionRecord execution) {
        execution.setDispatchExecutionState(
            record.isSuccess() ? DispatchExecutionState.SUCCEED : DispatchExecutionState.FAILED);
        execution.setDispatchMessage(record.getErrorMessage());
      }
    } else {
      recordValue =
          repositoryBusiness.getDispatchPlanExecution(
              record.getDispatchPlanId(), record.getDispatchPlanExecutionId());
      recordMetadata =
          new AdminRecordMetadata()
              .recordType(RecordType.COMMAND)
              .recordVersion(1)
              .brokerVersion(BROKER_VERSION)
              .valueLifeCycle(BusinessDispatchPlanExecutionLifeCycle.ACKNOWLEDGE)
              .valueType(AdminValueType.BUSINESS_DISPATCH_EXECUTION);
      // ack 的成败结果附着在命令值上传递，AcknowledgeProcessor 依据 dispatchExecutionState 分流
      if (recordValue instanceof final BusinessDispatchPlanExecutionRecord execution) {
        execution.setDispatchExecutionState(
            record.isSuccess() ? DispatchExecutionState.SUCCEED : DispatchExecutionState.FAILED);
        execution.setDispatchMessage(record.getErrorMessage());
        // 终态清空进度标记：remaining >= 0 是进度续期命令的语义标记，不能沿用存储值
        execution.setDispatchRemaining(-1);
      }
    }
    if (recordValue == null) {
      return new AppendResult.Rejected(AppendResult.RejectionReason.INVALID_ARGUMENT);
    }
    final AppendEntry appendEntry =
        RecordAppendEntryFactory.of(
            record.getDispatchPlanExecutionId(), recordMetadata, recordValue);
    return logStreamWriter.tryAppend(WriteContext.INTER_PARTITION, appendEntry);
  }

  /** 长时明细进度续期命令：业务面专用（冻结排干/数据传输），只附着剩余量，不动执行状态 */
  private AppendResult writeProgressCommand(final PartitionExecutionAckRecord record) {
    final UnifiedRecordValue recordValue =
        repositoryBusiness.getDispatchPlanExecution(
            record.getDispatchPlanId(), record.getDispatchPlanExecutionId());
    if (recordValue == null) {
      // 计划已完结后迟到的进度 ack 属正常竞态（传输完成 → 计划完结 → 尾随探测的续期到达），不告警
      LOGGER.info(
          "Progress ack arrived after dispatch execution gone, skip. plan id:{}，execution id:{}",
          record.getDispatchPlanId(),
          record.getDispatchPlanExecutionId());
      return new AppendResult.Rejected(AppendResult.RejectionReason.INVALID_ARGUMENT);
    }
    if (recordValue instanceof final BusinessDispatchPlanExecutionRecord execution) {
      // 剩余量 >= 0 即进度语义标记，AcknowledgeProcessor 据此走进度分支（不置终态、不推进状态机）
      execution.setDispatchRemaining(record.getRemaining());
    }
    final AdminRecordMetadata recordMetadata =
        new AdminRecordMetadata()
            .recordType(RecordType.COMMAND)
            .recordVersion(1)
            .brokerVersion(BROKER_VERSION)
            .valueLifeCycle(BusinessDispatchPlanExecutionLifeCycle.ACKNOWLEDGE)
            .valueType(AdminValueType.BUSINESS_DISPATCH_EXECUTION);
    final AppendEntry appendEntry =
        RecordAppendEntryFactory.of(
            record.getDispatchPlanExecutionId(), recordMetadata, recordValue);
    return logStreamWriter.tryAppend(WriteContext.INTER_PARTITION, appendEntry);
  }

  public void initAdmin(final PartitionMetadata metadata) {}
}
