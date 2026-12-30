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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.processor;

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decode;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.encode;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.ExecutionRecordFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionFreezeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionJoinRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionLeaveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionResumeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionStopRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionInfoMetaRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchType;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;

/**
 * 计划取消/失败的数据手术补偿（见 cluster-dispatch-design 技能 03 号文档 §9）：按 {@code execution_order}
 * 顺序重放计划明细，推导出每个分区当前的真实冻结态与手术期已摘除 follower，直接补发 RESUME 与 re-JOIN 执行消息——冻结分区绝不允许静默遗留。
 *
 * <p>补发为即时火发（不入计划明细）：ack 回流经既有幂等守卫（明细不存在直接跳过）自然消解；已 STOP 销毁的分区跳过两类补偿； {@code LEAVE -> re-JOIN}
 * 仅限数据手术计划（{@link BusinessDispatchType#CHANGE_PARTITION}），避免均衡计划取消后产生 RF+1 副本膨胀；补发 {@code RESUME}
 * 时优先解析分区当前实时 Leader。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class SurgeryCompensator {
  private static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;

  private SurgeryCompensator() {}

  static void compensate(final LogEventWriter writer, final BusinessDispatchPlanRecord plan) {
    final ClusterDispatchClient dispatchClient = writer.getDispatchClient();
    final ClusterTopologyService topologyService = writer.getClusterTopologyService();
    final long planId = plan.getDispatchPlanId();
    final boolean isSurgeryPlan =
        plan.getDispatchPlanType() == BusinessDispatchType.CHANGE_PARTITION;

    final List<BusinessDispatchPlanExecutionRecord> ordered = new ArrayList<>();
    for (final BusinessDispatchPlanExecutionRecord execution : plan.executionPlan()) {
      ordered.add(execution);
    }
    ordered.sort(Comparator.comparingInt(BusinessDispatchPlanExecutionRecord::getExecutionOrder));

    // 按时间线重放：支持同一捐赠分区多次手术（首轮 RESUME/JOIN 完成后二轮再次 FREEZE/LEAVE 仍准确追踪）
    final Map<PartitionId, String> frozenFallbackMember = new LinkedHashMap<>();
    final Map<PartitionId, Set<String>> removedSurgeryMembers = new LinkedHashMap<>();
    final Set<PartitionId> stoppedPartitions = new HashSet<>();

    for (final BusinessDispatchPlanExecutionRecord execution : ordered) {
      final DispatchExecutionState state = execution.getDispatchExecutionState();
      switch (execution.getExecutionType()) {
        case FREEZE -> {
          // EXECUTED 含在途（如刚落地的冻结）；WAIT 兼容历史在途未标 EXECUTED 行，RESUME 对健康分区幂等无害
          if (state == DispatchExecutionState.EXECUTED
              || state == DispatchExecutionState.SUCCEED
              || state == DispatchExecutionState.WAIT) {
            final PartitionFreezeRecord freeze =
                (PartitionFreezeRecord)
                    decode(execution.getPlanData(), PartitionExecutionType.FREEZE);
            final PartitionId partitionId =
                PartitionId.from(freeze.getPartitionGroup(), freeze.getPartitionId());
            if (!stoppedPartitions.contains(partitionId)) {
              frozenFallbackMember.put(partitionId, execution.executionMemberId());
            }
          }
        }
        case RESUME -> {
          if (state == DispatchExecutionState.SUCCEED) {
            final PartitionResumeRecord resume =
                (PartitionResumeRecord)
                    decode(execution.getPlanData(), PartitionExecutionType.RESUME);
            final PartitionId partitionId =
                PartitionId.from(resume.getPartitionGroup(), resume.getPartitionId());
            frozenFallbackMember.remove(partitionId);
          }
        }
        case LEAVE -> {
          if (isSurgeryPlan
              && (state == DispatchExecutionState.EXECUTED
                  || state == DispatchExecutionState.SUCCEED)) {
            final PartitionLeaveRecord leave =
                (PartitionLeaveRecord)
                    decode(execution.getPlanData(), PartitionExecutionType.LEAVE);
            final PartitionId partitionId =
                PartitionId.from(leave.getPartitionGroup(), leave.getPartitionId());
            if (!stoppedPartitions.contains(partitionId)) {
              removedSurgeryMembers
                  .computeIfAbsent(partitionId, ignored -> new LinkedHashSet<>())
                  .add(execution.executionMemberId());
            }
          }
        }
        case JOIN -> {
          if (isSurgeryPlan && state == DispatchExecutionState.SUCCEED) {
            final PartitionJoinRecord join =
                (PartitionJoinRecord) decode(execution.getPlanData(), PartitionExecutionType.JOIN);
            final PartitionId partitionId =
                PartitionId.from(
                    join.getPartitionMeta().getPartitionGroup(),
                    join.getPartitionMeta().getPartitionId());
            final Set<String> removed = removedSurgeryMembers.get(partitionId);
            if (removed != null) {
              removed.remove(execution.executionMemberId());
            }
          }
        }
        case STOP -> {
          if (state == DispatchExecutionState.SUCCEED) {
            final PartitionStopRecord stop =
                (PartitionStopRecord) decode(execution.getPlanData(), PartitionExecutionType.STOP);
            final PartitionId partitionId =
                PartitionId.from(stop.getPartitionGroup(), stop.getPartitionId());
            stoppedPartitions.add(partitionId);
            frozenFallbackMember.remove(partitionId);
            removedSurgeryMembers.remove(partitionId);
          }
        }
        default -> {}
      }
    }

    // RESUME 先于 re-JOIN 发出，优先指向拓扑实时 Leader，仅在无实时 Leader 时回落历史执行成员
    for (final Map.Entry<PartitionId, String> entry : frozenFallbackMember.entrySet()) {
      final PartitionId partitionId = entry.getKey();
      final MemberId liveLeader =
          topologyService != null ? topologyService.getPartitionLeader(partitionId) : null;
      final String memberId = liveLeader != null ? liveLeader.id() : entry.getValue();
      final PartitionResumeRecord resume =
          ExecutionRecordFactory.resume(planId, writer.nextKey(), memberId, partitionId);
      final byte[] encodedResume = encode(resume);
      writer.addSideEffect(() -> {
        dispatchClient.send(resume, encodedResume);
        LOGGER.warn("计划 {} 取消/失败补偿：分区 {} 已冻结未恢复，补发 RESUME 至 {}", planId, partitionId, memberId);
        return true;
      });
    }

    for (final Map.Entry<PartitionId, Set<String>> entry : removedSurgeryMembers.entrySet()) {
      final PartitionId partitionId = entry.getKey();
      for (final String memberId : entry.getValue()) {
        final PartitionJoinRecord join =
            ExecutionRecordFactory.join(
                planId, writer.nextKey(), memberId, findMeta(plan, partitionId));
        final byte[] encodedJoin = encode(join);
        writer.addSideEffect(() -> {
          dispatchClient.send(join, encodedJoin);
          LOGGER.warn(
              "计划 {} 取消/失败补偿：分区 {} 的 follower {} 已摘除未回归，补发 re-JOIN", planId, partitionId, memberId);
          return true;
        });
      }
    }
  }

  /** 补偿目标是恢复手术前副本拓扑：优先从 oldMeta 取分区元数据（缩容被摘分区仅存于 oldMeta），未命中再查目标 meta；均缺失直接抛出 */
  private static PartitionInfoMetaRecord findMeta(
      final BusinessDispatchPlanRecord plan, final PartitionId partitionId) {
    for (final PartitionInfoMetaRecordValue partitionMeta : plan.getOldMeta()) {
      if (partitionMeta.getPartitionId() == partitionId.id()
          && partitionMeta.getPartitionGroup().equals(partitionId.group())) {
        return (PartitionInfoMetaRecord) partitionMeta;
      }
    }
    for (final PartitionInfoMetaRecordValue partitionMeta : plan.getMeta()) {
      if (partitionMeta.getPartitionId() == partitionId.id()
          && partitionMeta.getPartitionGroup().equals(partitionId.group())) {
        return (PartitionInfoMetaRecord) partitionMeta;
      }
    }
    throw new IllegalArgumentException(
        "计划手术前后拓扑中均不存在分区 %s-%d，无法补发 re-JOIN".formatted(partitionId.group(), partitionId.id()));
  }
}
