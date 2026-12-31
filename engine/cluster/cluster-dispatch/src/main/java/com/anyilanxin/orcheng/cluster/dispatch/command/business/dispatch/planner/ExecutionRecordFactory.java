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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.*;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;

/**
 * 调度计划执行明细负载记录工厂，统一填充分区类型、执行类型、目标成员与计划归属信息。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ExecutionRecordFactory {

  private ExecutionRecordFactory() {}

  /**
   * 分区引导记录。入参 {@code partitionMeta} 为计划制定后该分区的完整最终拓扑（全量成员）， 记录内由 {@code targetMeta}
   * 字段携带（执行端据此落地分区元数据）， 引导期拓扑（{@code partitionMeta} 字段）自动取主成员单节点副本，其余成员由后续 JOIN 明细补齐； {@code
   * bootstrapSnapshot} 标识是否为镜像引导：计划从分区 1 起全量初始化（无既有分区，无数据可镜像）时为 false， 扩容新增分区（集群已有分区）时为
   * true，执行端据此决定是否从其他分区引导数据。
   */
  public static PartitionBootstrapRecord bootstrap(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionInfoMetaRecord partitionMeta,
      final boolean bootstrapSnapshot) {
    return new PartitionBootstrapRecord()
        .setPartitionMeta(bootstrapMemberMeta(partitionMeta, executionMemberId))
        .setTargetMeta(partitionMeta)
        .setExecutionType(PartitionExecutionType.BOOTSTRAP)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId)
        .setBootstrapSnapshot(bootstrapSnapshot);
  }

  /** 引导期分区拓扑：仅保留主成员（分区以单节点起步），其余成员由后续 JOIN 明细补齐 */
  private static PartitionInfoMetaRecord bootstrapMemberMeta(
      final PartitionInfoMetaRecord target, final String primaryMemberId) {
    final PartitionInfoMetaRecord bootstrapMeta =
        new PartitionInfoMetaRecord()
            .setPartitionGroup(target.getPartitionGroup())
            .setPartitionId(target.getPartitionId())
            .setTargetPriority(target.getTargetPriority())
            .setPrimaryMemberId(primaryMemberId);
    target
        .members()
        .forEach(member -> {
          if (member.getMemberId().equals(primaryMemberId)) {
            bootstrapMeta
                .members()
                .add()
                .setMemberId(member.getMemberId())
                .setPriority(member.getPriority());
          }
        });
    return bootstrapMeta;
  }

  /** 分区加入记录 */
  public static PartitionJoinRecord join(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionInfoMetaRecord partitionMeta) {
    return join(
        dispatchPlanId,
        dispatchPlanExecutionId,
        executionMemberId,
        partitionMeta,
        PartitionType.BUSINESS);
  }

  /** 分区加入记录（指定分区面类型，管理面扩容使用） */
  public static PartitionJoinRecord join(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionInfoMetaRecord partitionMeta,
      final PartitionType partitionType) {
    return new PartitionJoinRecord()
        .setPartitionMeta(partitionMeta)
        .setExecutionType(PartitionExecutionType.JOIN)
        .setPartitionType(partitionType)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 分区离开记录 */
  public static PartitionLeaveRecord leave(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId) {
    return leave(
        dispatchPlanId,
        dispatchPlanExecutionId,
        executionMemberId,
        partitionId,
        PartitionType.BUSINESS);
  }

  /** 分区离开记录（指定分区面类型，管理面缩容使用） */
  public static PartitionLeaveRecord leave(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId,
      final PartitionType partitionType) {
    return new PartitionLeaveRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.LEAVE)
        .setPartitionType(partitionType)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 分区停止记录（分区最后一个成员本地停止并销毁分区，不走 leave 协议，缩容时由被缩容分区 Leader 执行） */
  public static PartitionStopRecord stop(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId) {
    return new PartitionStopRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.STOP)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 分区数据合并记录（source 分区数据合并至 target 分区） */
  public static PartitionLeaveShardDataTransferRecord dataMerge(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId source,
      final PartitionId target) {
    return new PartitionLeaveShardDataTransferRecord()
        .fromPartitionId(source)
        .setTargetPartitionGroup(target.group())
        .setTargetPartitionId(target.id())
        .setExecutionType(PartitionExecutionType.LEAVE_SHARD_DATA_TRANSFER)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /**
   * 分区分片标识转移记录（source 分区分片标识符转移至 target 分区），分区移除时在数据合并明细之后追加， 执行端据此将 source 分区的分片标识符（shardId
   * 与代理分片集合）转移登记到 target 分区名下。
   */
  public static PartitionLeaveShardTransferRecord resourceTransfer(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId target,
      final PartitionId source) {
    return new PartitionLeaveShardTransferRecord()
        .fromPartitionId(target)
        .setSourceFromPartitionId(source)
        .setExecutionType(PartitionExecutionType.LEAVE_SHARD_TRANSFER)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /**
   * 分区冻结记录（数据手术前置）：冻结 = 停一切写者、保一切读者——关外部/跨分区命令入口、 停内部触发 checker 家族、在途命令跑干至 EL
   * 静止；drain=true（销毁侧）额外等待全部 sink 确认位追平 EL 末位。 见 cluster-dispatch-design 技能 03 号文档 §3。
   */
  public static PartitionFreezeRecord freeze(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId,
      final boolean drain) {
    return new PartitionFreezeRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.FREEZE)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId)
        .setDrain(drain);
  }

  /** 分区恢复记录（数据手术收尾）：checker 家族重扫补触发、开写入入口、清除不可用通告 */
  public static PartitionResumeRecord resume(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId) {
    return new PartitionResumeRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.RESUME)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 扩容新分区生命周期追平记录（BOOTSTRAP 及可选 donor 手术、JOIN 之后发往业务分区 1 Leader，与 register/remove 对称）。 */
  public static PartitionScaleUpRecord partitionScaleUp(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partition1Id,
      final int scaledUpPartitionId) {
    return new PartitionScaleUpRecord()
        .fromPartitionId(partition1Id)
        .setScaledUpPartitionId(scaledUpPartitionId)
        .setExecutionType(PartitionExecutionType.PARTITION_SCALE_UP)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 缩容移除分区生命周期清理记录（STOP 后下发给 1 分区 Leader：摘除受管分区、清队并推进阻塞中的在途分发）。 */
  public static PartitionRemoveRecord partitionRemove(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partition1Id,
      final int removedPartitionId) {
    return new PartitionRemoveRecord()
        .fromPartitionId(partition1Id)
        .setRemovedPartitionId(removedPartitionId)
        .setExecutionType(PartitionExecutionType.PARTITION_REMOVE)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 初始化业务分区受管台账登记记录（BOOTSTRAP(P1) 后下发给 1 分区主成员：批量预登记非 1 分区）。 */
  public static PartitionRegisterRecord partitionRegister(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partition1Id,
      final java.util.List<Integer> registeredPartitionIds) {
    return partitionRegister(
        dispatchPlanId,
        dispatchPlanExecutionId,
        executionMemberId,
        partition1Id,
        registeredPartitionIds,
        false);
  }

  /**
   * 业务分区受管台账登记记录（目标固定为 1 分区 Leader）： {@code scaleUpPreRegister=false} 用于初始化正式批量登记；{@code
   * scaleUpPreRegister=true} 用于扩容首条 {@code BOOTSTRAP} 之前登记存在即记账并钉住 {@code DISTRIBUTE_LOG} GC。
   */
  public static PartitionRegisterRecord partitionRegister(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partition1Id,
      final java.util.List<Integer> registeredPartitionIds,
      final boolean scaleUpPreRegister) {
    return new PartitionRegisterRecord()
        .fromPartitionId(partition1Id)
        .setRegisteredPartitionIds(registeredPartitionIds)
        .setScaleUpPreRegister(scaleUpPreRegister)
        .setExecutionType(PartitionExecutionType.PARTITION_REGISTER)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 分区移除 Sink 通知记录（缩容 STOP 销毁最后一个副本前下发给被缩分区 Leader，触发全部 Sink 的 {@code removed}）。 */
  public static PartitionSinkRemoveRecord sinkRemove(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId) {
    return new PartitionSinkRemoveRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.PARTITION_SINK_REMOVE)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }

  /** 分区外部 Sink 数据清空记录（下发给目标分区 Leader，触发全部 Sink 的分区级 {@code purge}）。 */
  public static PartitionSinkPurgeRecord sinkPurge(
      final long dispatchPlanId,
      final long dispatchPlanExecutionId,
      final String executionMemberId,
      final PartitionId partitionId) {
    return new PartitionSinkPurgeRecord()
        .fromPartitionId(partitionId)
        .setExecutionType(PartitionExecutionType.PARTITION_SINK_PURGE)
        .setPartitionType(PartitionType.BUSINESS)
        .setDispatchPlanId(dispatchPlanId)
        .setDispatchPlanExecutionId(dispatchPlanExecutionId)
        .setExecutionMemberId(executionMemberId);
  }
}
