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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.execution.processor;

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decode;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.execution.AbstractBusinessDispatchExecutionProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionFreezeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionRegisterRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionRemoveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionResumeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionScaleUpRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionSinkPurgeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionSinkRemoveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionBootstrapShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;

/**
 * 业务面执行明细执行中命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchExecutionExecutingProcessor
    extends AbstractBusinessDispatchExecutionProcessor {
  protected final LogEventWriter writer;
  private final ClusterDispatchClient dispatchClient;
  private final BusinessStore repositoryBusiness;
  private final ClusterTopologyService clusterTopologyService;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;

  public BusinessDispatchExecutionExecutingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    dispatchClient = writer.getDispatchClient();
    repositoryBusiness = writer.getRepository().businessRepository();
    clusterTopologyService = writer.getClusterTopologyService();
  }

  @Override
  public void processRecord(final AdminLogRecord<BusinessDispatchPlanExecutionRecord> record) {
    final BusinessDispatchPlanExecutionRecord value = record.getValue();
    final BusinessDispatchPlanRecord dispatchPlan =
        repositoryBusiness.getDispatchPlan(value.getDispatchPlanId());
    if (dispatchPlan == null
        || dispatchPlan.getDispatchState() == DispatchPlanState.SUCCEED
        || dispatchPlan.getDispatchState() == DispatchPlanState.FAILED
        || dispatchPlan.getDispatchState() == DispatchPlanState.CANCELED) {
      LOGGER.info(
          "业务面调度计划不存在或已终态，跳过明细下发。plan id:{}，execution id:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId());
      return;
    }
    final BusinessDispatchPlanExecutionRecord stored =
        repositoryBusiness.getDispatchPlanExecution(
            value.getDispatchPlanId(), value.getDispatchPlanExecutionId());
    if (stored == null) {
      LOGGER.warn(
          "收到未知业务面执行明细下发命令，跳过。plan id:{}，execution id:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId());
      return;
    }
    if (stored.getDispatchExecutionState() == DispatchExecutionState.SUCCEED
        || stored.getDispatchExecutionState() == DispatchExecutionState.FAILED) {
      LOGGER.info(
          "业务面执行明细已到达终态，跳过重复下发。plan id:{}，execution id:{}，state:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId(),
          stored.getDispatchExecutionState());
      return;
    }
    final long requestId = record.getRequestId();
    // 面向分区 Leader 的控制明细下发前动态解析当前最新 Leader，避免切主/re-JOIN 后向陈旧成员死循环重试
    final PartitionId leaderTarget = leaderTargetPartition(value);
    if (leaderTarget != null && clusterTopologyService != null) {
      final MemberId liveLeader = clusterTopologyService.getPartitionLeader(leaderTarget);
      if (liveLeader == null) {
        LOGGER.warn(
            "目标分区 {}-{} 暂无 Leader，延迟重试明细。plan id:{}，execution id:{}，type:{}",
            leaderTarget.group(),
            leaderTarget.id(),
            value.getDispatchPlanId(),
            value.getDispatchPlanExecutionId(),
            value.getExecutionType());
        scheduleExecutionRetry(requestId, value);
        return;
      }
      value.setExecutionMemberId(liveLeader.id());
    }
    value.setDispatchExecutionState(DispatchExecutionState.EXECUTED);
    value.setDispatchStartTime(writer.millis());
    writer.addEvent(
        value.getDispatchPlanExecutionId(),
        BusinessDispatchPlanExecutionLifeCycle.EXECUTED,
        record.getRequestId(),
        value);
    LOGGER.info(
        "\n\n------->当前执行信息。order:{},execution id:{}，execution type:{}<-------\n",
        value.getExecutionOrder(),
        value.getDispatchPlanExecutionId(),
        value.getExecutionType());
    // 发出调度消息的同时注册 ack 看门狗：到期无响应由延迟任务重新下发；网络下发延后至日志追加与本地事务提交后执行
    scheduleExecutionRetry(requestId, value);
    final BusinessDispatchPlanExecutionRecord snapshot = new BusinessDispatchPlanExecutionRecord();
    final UnsafeBuffer snapshotBuffer = new UnsafeBuffer(new byte[value.getLength()]);
    value.write(snapshotBuffer, 0);
    snapshot.wrap(snapshotBuffer, 0, snapshotBuffer.capacity());
    final byte[] planData = snapshot.getPlanData();
    writer.addSideEffect(() -> {
      dispatchClient.send(snapshot, planData);
      return true;
    });
  }

  @Override
  public BusinessDispatchPlanExecutionLifeCycle valueLifeCycle() {
    return BusinessDispatchPlanExecutionLifeCycle.EXECUTING;
  }

  private static PartitionId leaderTargetPartition(
      final BusinessDispatchPlanExecutionRecord execution) {
    final PartitionExecutionType type = execution.getExecutionType();
    final byte[] planData = execution.getPlanData();
    return switch (type) {
      case PARTITION_REGISTER -> {
        final PartitionRegisterRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case PARTITION_SCALE_UP -> {
        final PartitionScaleUpRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case PARTITION_REMOVE -> {
        final PartitionRemoveRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case FREEZE -> {
        final PartitionFreezeRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case RESUME -> {
        final PartitionResumeRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case LEAVE_SHARD_DATA_TRANSFER -> {
        final PartitionLeaveShardDataTransferRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case LEAVE_SHARD_TRANSFER -> {
        final PartitionLeaveShardTransferRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case BOOTSTRAP_SHARD_TRANSFER -> {
        final PartitionBootstrapShardTransferRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case PARTITION_SINK_REMOVE -> {
        final PartitionSinkRemoveRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      case PARTITION_SINK_PURGE -> {
        final PartitionSinkPurgeRecord r = decode(planData, type);
        yield PartitionId.from(r.getPartitionGroup(), r.getPartitionId());
      }
      default -> null;
    };
  }
}
