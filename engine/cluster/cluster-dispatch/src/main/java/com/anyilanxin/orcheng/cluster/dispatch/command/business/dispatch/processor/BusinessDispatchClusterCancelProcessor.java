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

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.DispatchEventBroadcaster;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.AbstractBusinessDispatchProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.dispatch.planner.BusinessDispatchPlanMaker;
import com.anyilanxin.orcheng.cluster.dispatch.command.delayed.DelayedDelayChecker;
import com.anyilanxin.orcheng.configuration.broker.BusinessRaftCfg;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.business.query.BusinessDispatchQueryResponseRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.commandapi.business.BusinessDispatchApiValueLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import org.slf4j.Logger;

/**
 * 业务面调度计划取消命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchClusterCancelProcessor extends AbstractBusinessDispatchProcessor {
  protected final LogEventWriter writer;
  private final BusinessRaftCfg businessRaft;
  private final ClusterMembershipService membershipService;
  private final BusinessStore repositoryBusiness;
  private final DelayedDelayChecker delayChecker;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;
  private final BusinessDispatchPlanMaker planGenerator;

  public BusinessDispatchClusterCancelProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final SqliteAdminStore repository = writer.getRepository();
    repositoryBusiness = repository.businessRepository();
    businessRaft = writer.getBusinessRaft();
    membershipService = writer.getMembershipService();
    delayChecker = writer.getDelayChecker();
    planGenerator = new BusinessDispatchPlanMaker(writer);
  }

  @Override
  public void processRecord(final AdminLogRecord<BusinessDispatchPlanRecord> record) {
    final BusinessDispatchPlanRecord value = record.getValue();
    final long requestId = record.getRequestId();
    // 从仓储加载权威计划记录（避免 CANCELING 携带空壳/过期状态覆盖元数据）
    final BusinessDispatchPlanRecord dispatchPlan =
        repositoryBusiness.getDispatchPlan(value.getDispatchPlanId());
    if (dispatchPlan == null) {
      LOGGER.warn("取消业务面调度计划失败，计划不存在。plan id:{}", value.getDispatchPlanId());
      if (requestId > 0) {
        writer.adErrorResponse(requestId, -1, "待取消的业务面调度计划不存在: " + value.getDispatchPlanId());
      }
      return;
    }
    if (dispatchPlan.getDispatchState() == DispatchPlanState.SUCCEED
        || dispatchPlan.getDispatchState() == DispatchPlanState.FAILED
        || dispatchPlan.getDispatchState() == DispatchPlanState.CANCELED) {
      LOGGER.info(
          "业务面调度计划已终态，跳过重复取消。plan id:{}，state:{}",
          dispatchPlan.getDispatchPlanId(),
          dispatchPlan.getDispatchState());
      respondCanceled(requestId, dispatchPlan);
      return;
    }
    LOGGER.info("\n\n------->调度计划取消，补偿数据手术后终结<-------\n{}\n", dispatchPlan);
    // 终结前先补发 RESUME/re-JOIN：已冻结分区与已摘除 follower 绝不允许静默遗留（03 号文档 §9）
    SurgeryCompensator.compensate(writer, dispatchPlan);
    dispatchPlan.setDispatchState(DispatchPlanState.CANCELED);
    writer.addEvent(
        dispatchPlan.getDispatchPlanId(),
        BusinessDispatchPlanLifeCycle.CANCELED,
        requestId,
        dispatchPlan);
    writer.announceDispatch(DispatchEventBroadcaster.BUSINESS, dispatchPlan.getDispatchPlanId());
    respondCanceled(requestId, dispatchPlan);
  }

  private void respondCanceled(final long requestId, final BusinessDispatchPlanRecord plan) {
    if (requestId <= 0) {
      return;
    }
    final var response = new BusinessDispatchQueryResponseRecord().setDispatchPlan(plan);
    final BusinessClusterMetaRecord clusterMeta = repositoryBusiness.getClusterMeta();
    if (clusterMeta != null) {
      response.setClusterMeta(clusterMeta);
    }
    writer.adResponse(
        BusinessDispatchApiValueLifeCycle.CHANGE_CANCEL_RESPONSE, requestId, response);
  }

  @Override
  public BusinessDispatchPlanLifeCycle valueLifeCycle() {
    return BusinessDispatchPlanLifeCycle.CANCELING;
  }
}
