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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.processor;

import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.decode;
import static com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize.encode;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.copyInto;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.PartitionMemberInfo;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.DispatchEventBroadcaster;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.AbstractBusinessDispatchProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.ExecutionRecordFactory;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.*;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionBootstrapShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionBootstrapShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionInfoMetaRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionType;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardMetaLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.partition.PartitionShardStore;
import com.anyilanxin.orcheng.structpack.value.IntegerValue;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.LongSupplier;
import org.slf4j.Logger;

/**
 * 业务面调度计划执行中命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchClusterExecutingProcessor extends AbstractBusinessDispatchProcessor {
  protected final LogEventWriter writer;
  private final BusinessStore repositoryBusiness;
  private final PartitionShardStore partitionShardRepository;
  private final LongSupplier repositoryKey;
  private final ClusterTopologyService clusterTopologyService;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;

  public BusinessDispatchClusterExecutingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final SqliteAdminStore repository = writer.getRepository();
    repositoryBusiness = repository.businessRepository();
    partitionShardRepository = repository.partitionShardRepository();
    repositoryKey = repository.keyRepository();
    clusterTopologyService = writer.getClusterTopologyService();
  }

  @Override
  public void processRecord(final AdminLogRecord<BusinessDispatchPlanRecord> record) {
    final BusinessDispatchPlanRecord planRecord = record.getValue();
    final BusinessDispatchPlanRecord dispatchPlan =
        repositoryBusiness.getDispatchPlan(planRecord.getDispatchPlanId());
    if (dispatchPlan == null) {
      throw new RuntimeException("计划不存在");
    }
    if (dispatchPlan.executionPlan().isEmpty()) {
      LOGGER.info("\n\n------->调度计划执行内容为空，直接完成<-------\n");
      dispatchPlan.setDispatchState(DispatchPlanState.SUCCEED);
      writer.addEvent(
          dispatchPlan.getDispatchPlanId(),
          BusinessDispatchPlanLifeCycle.COMPLETED,
          record.getRequestId(),
          dispatchPlan);
    } else {
      handleBootstrapExecutionShard(dispatchPlan, record.getRequestId());
      LOGGER.info("\n\n------->调度计划生成成功<-------\n");
      final StringBuffer stringBuffer = new StringBuffer();
      for (final BusinessDispatchPlanExecutionRecord executionRecord :
          dispatchPlan.executionPlan()) {
        stringBuffer
            .append("\n")
            .append("执行 id:")
            .append(executionRecord.getDispatchPlanExecutionId())
            .append("\n")
            .append("调度 order:")
            .append(executionRecord.getExecutionOrder())
            .append("\n")
            .append("调度 type:")
            .append(executionRecord.getExecutionType())
            .append("\n");
      }
      stringBuffer.append("\n");
      LOGGER.info("\n------->完整执行信息<-------\n{}", stringBuffer);
      dispatchPlan.setDispatchState(DispatchPlanState.EXECUTED);
      writer.addEvent(
          dispatchPlan.getDispatchPlanId(),
          BusinessDispatchPlanLifeCycle.EXECUTED,
          record.getRequestId(),
          dispatchPlan);
      writer.announceDispatch(DispatchEventBroadcaster.BUSINESS, dispatchPlan.getDispatchPlanId());
      final BusinessDispatchPlanExecutionRecord planExecutionRecord =
          dispatchPlan.executionPlan().get(0);
      writer.addCommand(
          planExecutionRecord.getDispatchPlanExecutionId(),
          BusinessDispatchPlanExecutionLifeCycle.EXECUTING,
          record.getRequestId(),
          planExecutionRecord);
    }
  }

  /**
   * 引导分区分片处理：遍历原始执行计划重建新数组，遇到引导明细即查询可迁移的代理分片（事件同步应用， 上一条引导发出的转移移除已生效，本次查询不会再包含已迁移分片），迁移分片升格为分区自身
   * shardId， 源分区指向捐赠分区，无分片可迁移时自动申请新分片； 接受迁移的引导明细后追加捐赠分区数据手术序列 （收敛单副本 → 冻结 → 拆分拉取 → 删除被移走数据 → 恢复 →
   * re-JOIN，见 {@link #appendTransferExecutions}）。 若一条转移明细都未插入，原明细上的变更 （shardId 回填、planData
   * 重编码）已直接生效，无需替换数组。
   */
  private void handleBootstrapExecutionShard(
      final BusinessDispatchPlanRecord dispatchPlan, final long requestId) {
    // 预扫描扩容引导新分区集合：在首条扩容 BOOTSTRAP 之前向 1 分区 Leader 下发 scaleUpPreRegister=true 登记
    // （「只要登记存在即记账」），持久化冻结 DISTRIBUTE_LOG GC 并让后续新部署天然入队
    final List<Integer> scaleUpPartitionIds = new ArrayList<>();
    String scaleUpPartitionGroup = null;
    for (final BusinessDispatchPlanExecutionRecord executionRecord : dispatchPlan.executionPlan()) {
      if (executionRecord.getExecutionType() != PartitionExecutionType.BOOTSTRAP) {
        continue;
      }
      final PartitionBootstrapRecord bootstrapRecord =
          decode(executionRecord.getPlanData(), PartitionExecutionType.BOOTSTRAP);
      if (bootstrapRecord.isBootstrapSnapshot()) {
        final PartitionInfoMetaRecord targetMeta = bootstrapRecord.getTargetMeta();
        if (targetMeta.getPartitionId()
            != com.anyilanxin.orcheng.protocol.common.Protocol.DEPLOYMENT_PARTITION) {
          scaleUpPartitionIds.add(targetMeta.getPartitionId());
          if (scaleUpPartitionGroup == null) {
            scaleUpPartitionGroup = targetMeta.getPartitionGroup();
          }
        }
      }
    }
    final List<Integer> distinctScaleUpIds =
        scaleUpPartitionIds.stream().distinct().sorted().toList();
    boolean scaleUpGcPinned = false;
    PartitionId scaleUpP1Id = null;
    MemberId scaleUpP1Leader = null;
    if (!distinctScaleUpIds.isEmpty()) {
      scaleUpP1Id =
          PartitionId.from(
              scaleUpPartitionGroup,
              com.anyilanxin.orcheng.protocol.common.Protocol.DEPLOYMENT_PARTITION);
      scaleUpP1Leader = clusterTopologyService.getPartitionLeader(scaleUpP1Id);
      if (scaleUpP1Leader == null) {
        throw new IllegalStateException(
            "部署分区 %s-%d 暂无 Leader，无法预登记扩容分区并下发生命周期命令"
                .formatted(scaleUpP1Id.group(), scaleUpP1Id.id()));
      }
    }
    Integer pendingScaleUpPartitionId = null;
    long pendingScaleUpPlanId = -1L;

    final List<BusinessDispatchPlanExecutionRecord> rebuilt = new ArrayList<>();
    for (final BusinessDispatchPlanExecutionRecord executionRecord : dispatchPlan.executionPlan()) {
      if (executionRecord.getExecutionType() != PartitionExecutionType.BOOTSTRAP) {
        if (pendingScaleUpPartitionId != null) {
          final boolean isOwnJoin =
              executionRecord.getExecutionType() == PartitionExecutionType.JOIN
                  && decode(executionRecord.getPlanData(), PartitionExecutionType.JOIN)
                      instanceof PartitionJoinRecord joinRecord
                  && joinRecord.getPartitionMeta().getPartitionId() == pendingScaleUpPartitionId;
          if (!isOwnJoin) {
            // 紧随 BOOTSTRAP(Pk) 之后的全部 JOIN(Pk) 已收集完毕：向业务分区 1 Leader 插入 PARTITION_SCALE_UP(P1, Pk)
            appendExecution(
                rebuilt,
                ExecutionRecordFactory.partitionScaleUp(
                    pendingScaleUpPlanId,
                    repositoryKey.getAsLong(),
                    scaleUpP1Leader.id(),
                    scaleUpP1Id,
                    pendingScaleUpPartitionId));
            pendingScaleUpPartitionId = null;
            pendingScaleUpPlanId = -1L;
          }
        }
        final BusinessDispatchPlanExecutionRecord planExecutionRecord =
            new BusinessDispatchPlanExecutionRecord();
        copyInto(executionRecord, planExecutionRecord);
        rebuilt.add(planExecutionRecord);
        if (executionRecord.getExecutionType() == PartitionExecutionType.LEAVE_SHARD_TRANSFER) {
          final byte[] planData = executionRecord.getPlanData();
          final PartitionLeaveShardTransferRecord leaveResourceTransferRecord =
              decode(planData, PartitionExecutionType.LEAVE_SHARD_TRANSFER);
          final PartitionShardRecord value = new PartitionShardRecord();
          value.setSourcePartitionId(leaveResourceTransferRecord.getSourcePartitionId());
          value.setSourcePartitionGroup(leaveResourceTransferRecord.getSourcePartitionGroup());
          value.setPartitionGroup(leaveResourceTransferRecord.getPartitionGroup());
          value.setPartitionId(leaveResourceTransferRecord.getPartitionId());
          for (final IntegerValue proxiedShardId : leaveResourceTransferRecord.proxiedShardIds()) {
            value.proxiedShardIds().add().setValue(proxiedShardId.getValue());
          }
          writer.addEvent(PartitionShardLifeCycle.TRANSFERRED_ADD, requestId, value);
        }
      } else {
        if (pendingScaleUpPartitionId != null) {
          appendExecution(
              rebuilt,
              ExecutionRecordFactory.partitionScaleUp(
                  pendingScaleUpPlanId,
                  repositoryKey.getAsLong(),
                  scaleUpP1Leader.id(),
                  scaleUpP1Id,
                  pendingScaleUpPartitionId));
          pendingScaleUpPartitionId = null;
          pendingScaleUpPlanId = -1L;
        }
        final PartitionBootstrapRecord bootstrapRecord =
            decode(executionRecord.getPlanData(), PartitionExecutionType.BOOTSTRAP);
        final PartitionInfoMetaRecord targetMeta = bootstrapRecord.getTargetMeta();
        if (!bootstrapRecord.isBootstrapSnapshot()) {
          final PartitionShardRecord partitionShard = applyNewShard(targetMeta, requestId);
          final BusinessDispatchPlanExecutionRecord planExecutionRecord =
              fillBootstrapShard(executionRecord, bootstrapRecord, partitionShard);
          rebuilt.add(planExecutionRecord);
          // 全新初始化集群：在 BOOTSTRAP(P1) 之后立即向 1 分区预登记全部非 1 业务分区（单分区不追加）
          if (targetMeta.getPartitionId()
              == com.anyilanxin.orcheng.protocol.common.Protocol.DEPLOYMENT_PARTITION) {
            final List<Integer> nonOnePartitionIds =
                dispatchPlan.getMeta().stream()
                    .map(PartitionInfoMetaRecordValue::getPartitionId)
                    .filter(
                        id ->
                            id
                                != com.anyilanxin.orcheng.protocol.common.Protocol
                                    .DEPLOYMENT_PARTITION)
                    .distinct()
                    .sorted()
                    .toList();
            if (!nonOnePartitionIds.isEmpty()) {
              appendExecution(
                  rebuilt,
                  ExecutionRecordFactory.partitionRegister(
                      executionRecord.getDispatchPlanId(),
                      repositoryKey.getAsLong(),
                      bootstrapRecord.executionMemberId(),
                      PartitionId.from(targetMeta.getPartitionGroup(), targetMeta.getPartitionId()),
                      nonOnePartitionIds));
            }
          }
        } else {
          if (!scaleUpGcPinned && !distinctScaleUpIds.isEmpty()) {
            appendExecution(
                rebuilt,
                ExecutionRecordFactory.partitionRegister(
                    executionRecord.getDispatchPlanId(),
                    repositoryKey.getAsLong(),
                    scaleUpP1Leader.id(),
                    scaleUpP1Id,
                    distinctScaleUpIds,
                    true));
            scaleUpGcPinned = true;
          }
          final PartitionShardRecord transferPartitionShard = nextTransfer(targetMeta, requestId);
          if (transferPartitionShard != null) {
            final BusinessDispatchPlanExecutionRecord planExecutionRecord =
                fillBootstrapShard(executionRecord, bootstrapRecord, transferPartitionShard);
            rebuilt.add(planExecutionRecord);
            appendTransferExecutions(
                executionRecord.getDispatchPlanId(),
                bootstrapRecord,
                transferPartitionShard,
                dispatchPlan.getMeta(),
                rebuilt);
          } else {
            final PartitionShardRecord partitionShard = applyNewShard(targetMeta, requestId);
            final BusinessDispatchPlanExecutionRecord planExecutionRecord =
                fillBootstrapShard(executionRecord, bootstrapRecord, partitionShard);
            rebuilt.add(planExecutionRecord);
          }
          // 延迟至该分区的全部 JOIN 完成后再向业务分区 1 Leader 插入 PARTITION_SCALE_UP(P1, Pk)
          pendingScaleUpPartitionId = targetMeta.getPartitionId();
          pendingScaleUpPlanId = executionRecord.getDispatchPlanId();
        }
      }
    }
    if (pendingScaleUpPartitionId != null) {
      appendExecution(
          rebuilt,
          ExecutionRecordFactory.partitionScaleUp(
              pendingScaleUpPlanId,
              repositoryKey.getAsLong(),
              scaleUpP1Leader.id(),
              scaleUpP1Id,
              pendingScaleUpPartitionId));
    }
    if (rebuilt.size() == dispatchPlan.executionPlan().size()) {
      return;
    }
    dispatchPlan.executionPlan().reset();
    dispatchPlan.setExecutionPlan(rebuilt);
    renumberExecutionOrder(dispatchPlan);
  }

  private BusinessDispatchPlanExecutionRecord fillBootstrapShard(
      final BusinessDispatchPlanExecutionRecord executionRecord,
      final PartitionBootstrapRecord bootstrapRecord,
      final PartitionShardRecord partitionShard) {
    bootstrapRecord.setShardId(partitionShard.getShardId());
    executionRecord.setPlanData(encode(bootstrapRecord));
    final BusinessDispatchPlanExecutionRecord planExecutionRecord =
        new BusinessDispatchPlanExecutionRecord();
    copyInto(executionRecord, planExecutionRecord);
    return planExecutionRecord;
  }

  /**
   * 选取可迁移代理分片数量最多的分区，取其首个代理分片升格为引导分区自身 shardId：发 APPLIED 事件落库新分区分片， 发 TRANSFERRED_REMOVE
   * 事件从捐赠分区分片记录中移除该分片，返回指向捐赠分区的分片记录；无可用分片返回 null
   */
  private PartitionShardRecord nextTransfer(
      final PartitionInfoMetaRecord targetMeta, final long requestId) {
    final PartitionShardRecord partitionShardRecord =
        partitionShardRepository.getPartitionProxiedShards().stream()
            .max(Comparator.comparingInt(resource -> resource.getProxiedShardIds().size()))
            .orElse(null);
    if (partitionShardRecord == null) {
      return null;
    }
    final IntegerValue proxiedShardIdValue = partitionShardRecord.proxiedShardIds().get(0);
    final int proxiedShardId = proxiedShardIdValue.getValue();
    final PartitionShardRecord partitionShard =
        new PartitionShardRecord()
            .setPartitionGroup(targetMeta.getPartitionGroup())
            .setPartitionId(targetMeta.getPartitionId())
            .setShardId(proxiedShardId)
            .setSourcePartitionGroup(partitionShardRecord.getPartitionGroup())
            .setSourcePartitionId(partitionShardRecord.getPartitionId());
    // 标记捐赠分区该代理分片已被迁出，应用侧从捐赠分区分片记录中移除
    final PartitionShardRecord donatorRemove =
        new PartitionShardRecord()
            .setPartitionGroup(partitionShardRecord.getPartitionGroup())
            .setPartitionId(partitionShardRecord.getPartitionId())
            .setShardId(proxiedShardId);
    writer.addEvent(PartitionShardLifeCycle.APPLIED, requestId, partitionShard);
    writer.addEvent(PartitionShardLifeCycle.TRANSFERRED_REMOVE, requestId, donatorRemove);
    return partitionShard;
  }

  /** 无迁移分片可复用时自动申请新分片：分片标识符从全局元数据递增分配 */
  private PartitionShardRecord applyNewShard(
      final PartitionInfoMetaRecord partitionMeta, final long requestId) {
    final PartitionShardMetaRecord resourceMeta = partitionShardRepository.getPartitionShardMeta();
    resourceMeta.setMaxPartitionShardId(resourceMeta.getMaxPartitionShardId() + 1);
    final PartitionShardRecord partitionShard =
        new PartitionShardRecord()
            .setPartitionGroup(partitionMeta.getPartitionGroup())
            .setPartitionId(partitionMeta.getPartitionId())
            .setShardId(resourceMeta.getMaxPartitionShardId());
    writer.addEvent(PartitionShardMetaLifeCycle.UPDATED, requestId, resourceMeta);
    writer.addEvent(PartitionShardLifeCycle.APPLIED, requestId, partitionShard);
    return partitionShard;
  }

  /**
   * 引导明细后追加捐赠分区数据手术序列（见 cluster-dispatch-design 技能 03 号文档 §5）： donor 收敛单副本（LEAVE followers）→
   * 冻结（drain=false 存活侧）→ 拆分数据转移（引导分区成员按分片 id 拉取镜像并安装）→ 删除被移走数据并移除分片台账（donor leader）→ 恢复 → re-JOIN
   * 恢复期望副本。 RESUME 先于 re-JOIN 保证领导确定性（JOIN 发给 follower 本人，不依赖 Leader 身份）。
   */
  private void appendTransferExecutions(
      final long dispatchPlanId,
      final PartitionBootstrapRecord bootstrapRecord,
      final PartitionShardRecord transferPartitionShard,
      final List<PartitionInfoMetaRecordValue> planMeta,
      final List<BusinessDispatchPlanExecutionRecord> rebuilt) {
    final PartitionId sourcePartitionId =
        PartitionId.from(
            transferPartitionShard.getSourcePartitionGroup(),
            transferPartitionShard.getSourcePartitionId());
    final MemberId sourceLeader = clusterTopologyService.getPartitionLeader(sourcePartitionId);
    if (sourceLeader == null) {
      throw new IllegalArgumentException(
          "捐赠分区 %s-%d 暂无 Leader，无法制定分片转移明细"
              .formatted(sourcePartitionId.group(), sourcePartitionId.id()));
    }
    final PartitionInfoMetaRecord donorMeta = findDonorMeta(planMeta, sourcePartitionId);
    // donor 收敛单副本：逐 follower LEAVE（发给 follower 本人）
    final List<PartitionMemberInfo> donorMembers =
        clusterTopologyService.getPartitionMemberInfo(sourcePartitionId);
    for (final PartitionMemberInfo donorMember : donorMembers) {
      if (!sourceLeader.equals(donorMember.getMemberId())) {
        appendExecution(
            rebuilt,
            ExecutionRecordFactory.leave(
                dispatchPlanId,
                repositoryKey.getAsLong(),
                donorMember.getMemberId().id(),
                sourcePartitionId));
      }
    }
    // donor 冻结（存活侧 drain=false：只需引擎静止，不等 sink 排干）
    appendExecution(
        rebuilt,
        ExecutionRecordFactory.freeze(
            dispatchPlanId,
            repositoryKey.getAsLong(),
            sourceLeader.id(),
            sourcePartitionId,
            false));
    // 拆分数据转移：引导节点从捐赠分区（sourcePartition）按分片 id 拉取拆分镜像，在引导分区成员执行
    final PartitionInfoMetaRecord partitionMeta = bootstrapRecord.getPartitionMeta();
    final PartitionBootstrapShardDataTransferRecord dataTransfer =
        new PartitionBootstrapShardDataTransferRecord()
            .setPartitionType(PartitionType.BUSINESS)
            .setExecutionType(PartitionExecutionType.BOOTSTRAP_SHARD_DATA_TRANSFER)
            .setExecutionMemberId(bootstrapRecord.executionMemberId())
            .setPartitionGroup(partitionMeta.getPartitionGroup())
            .setPartitionId(partitionMeta.getPartitionId())
            .setSourcePartitionGroup(transferPartitionShard.getSourcePartitionGroup())
            .setShardId(transferPartitionShard.getShardId())
            .setSourcePartitionId(transferPartitionShard.getSourcePartitionId())
            .setDispatchPlanId(dispatchPlanId)
            .setDispatchPlanExecutionId(repositoryKey.getAsLong());
    appendExecution(rebuilt, dataTransfer);
    // 删除 donor 被移走数据并标记分片已迁出：仅需捐赠分区 leader 执行（数据删除幂等），busimeta 变更经 raft 同步副本
    final PartitionBootstrapShardTransferRecord resourceTransfer =
        new PartitionBootstrapShardTransferRecord()
            .setPartitionType(PartitionType.BUSINESS)
            .setExecutionType(PartitionExecutionType.BOOTSTRAP_SHARD_TRANSFER)
            .setExecutionMemberId(sourceLeader.id())
            .setPartitionGroup(sourcePartitionId.group())
            .setPartitionId(sourcePartitionId.id())
            .setDispatchPlanId(dispatchPlanId)
            .setDispatchPlanExecutionId(repositoryKey.getAsLong())
            .setShardId(transferPartitionShard.getShardId());
    appendExecution(rebuilt, resourceTransfer);
    // donor 恢复（仍在单副本时执行，Leader 与计划指定一致），随后 re-JOIN 恢复期望副本
    appendExecution(
        rebuilt,
        ExecutionRecordFactory.resume(
            dispatchPlanId, repositoryKey.getAsLong(), sourceLeader.id(), sourcePartitionId));
    for (final PartitionMemberInfo donorMember : donorMembers) {
      if (!sourceLeader.equals(donorMember.getMemberId())) {
        appendExecution(
            rebuilt,
            ExecutionRecordFactory.join(
                dispatchPlanId,
                repositoryKey.getAsLong(),
                donorMember.getMemberId().id(),
                donorMeta));
      }
    }
  }

  /** 从计划目标拓扑中取捐赠分区条目（re-JOIN 明细的分区元数据来源）；缺失即编排前置不满足，直接抛出 */
  private PartitionInfoMetaRecord findDonorMeta(
      final List<PartitionInfoMetaRecordValue> planMeta, final PartitionId sourcePartitionId) {
    for (final PartitionInfoMetaRecordValue partitionMeta : planMeta) {
      if (partitionMeta.getPartitionId() == sourcePartitionId.id()
          && partitionMeta.getPartitionGroup().equals(sourcePartitionId.group())) {
        return (PartitionInfoMetaRecord) partitionMeta;
      }
    }
    throw new IllegalArgumentException(
        "计划目标拓扑中不存在捐赠分区 %s-%d，无法制定 re-JOIN 明细"
            .formatted(sourcePartitionId.group(), sourcePartitionId.id()));
  }

  /** 向重建数组追加一条执行明细并填充公共字段（id、负载、目标成员），字段与计划制定侧 addExecution 保持一致 */
  private void appendExecution(
      final List<BusinessDispatchPlanExecutionRecord> rebuilt, final UnifiedRecordValue payload) {
    final PartitionExecutionRecordValue executionPayload = (PartitionExecutionRecordValue) payload;
    final BusinessDispatchPlanExecutionRecord executionRecord =
        new BusinessDispatchPlanExecutionRecord();
    rebuilt.add(executionRecord);
    executionRecord
        .setDispatchPlanId(executionPayload.getDispatchPlanId())
        .setDispatchPlanExecutionId(executionPayload.getDispatchPlanExecutionId())
        .setPlanData(encode(payload))
        .setDispatchMemberId(executionPayload.executionMemberId())
        .setPartitionType(PartitionType.BUSINESS)
        .setExecutionType(executionPayload.getExecutionType())
        .setExecutionMemberId(executionPayload.executionMemberId());
  }

  /** 插入转移明细后按列表顺序重编全部明细的执行顺序 */
  private void renumberExecutionOrder(final BusinessDispatchPlanRecord dispatchPlan) {
    int order = 0;
    for (final BusinessDispatchPlanExecutionRecord executionRecord : dispatchPlan.executionPlan()) {
      executionRecord.setExecutionOrder(order++);
    }
  }

  @Override
  public BusinessDispatchPlanLifeCycle valueLifeCycle() {
    return BusinessDispatchPlanLifeCycle.EXECUTING;
  }
}
