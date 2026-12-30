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
package com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.processor;

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.DispatchEventBroadcaster;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.AbstractAdminDispatchProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.planner.AdminDispatchPlanMaker;
import com.anyilanxin.orcheng.cluster.dispatch.command.delayed.DelayedDelayChecker;
import com.anyilanxin.orcheng.configuration.broker.ManageRaftCfg;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.admin.query.AdminDispatchQueryResponseRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.commandapi.admin.AdminDispatchApiValueLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import org.slf4j.Logger;

/**
 * 管理面调度计划取消命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class AdminDispatchClusterCancelProcessor extends AbstractAdminDispatchProcessor {
  protected final LogEventWriter writer;
  private final AdminDomainStore repositoryAdmin;
  private final ManageRaftCfg adminRaft;
  private final ClusterMembershipService membershipService;
  private final DelayedDelayChecker delayChecker;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;
  private final AdminDispatchPlanMaker planMaker;

  public AdminDispatchClusterCancelProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final SqliteAdminStore repository = writer.getRepository();
    repositoryAdmin = repository.adminRepository();
    adminRaft = writer.getAdminRaft();
    membershipService = writer.getMembershipService();
    delayChecker = writer.getDelayChecker();
    planMaker = new AdminDispatchPlanMaker(writer);
  }

  @Override
  public void processRecord(final AdminLogRecord<AdminDispatchPlanRecord> record) {
    final AdminDispatchPlanRecord value = record.getValue();
    final long requestId = record.getRequestId();
    // 从仓储加载权威计划记录（管理面单槽存储，同时核验 planId）
    final AdminDispatchPlanRecord dispatchPlan = repositoryAdmin.getDispatchPlan();
    if (dispatchPlan == null || dispatchPlan.getDispatchPlanId() != value.getDispatchPlanId()) {
      LOGGER.warn("取消管理面调度计划失败，计划不存在或已过期。plan id:{}", value.getDispatchPlanId());
      if (requestId > 0) {
        writer.adErrorResponse(requestId, -1, "待取消的管理面调度计划不存在或已过期: " + value.getDispatchPlanId());
      }
      return;
    }
    if (dispatchPlan.getDispatchState() == DispatchPlanState.SUCCEED
        || dispatchPlan.getDispatchState() == DispatchPlanState.FAILED
        || dispatchPlan.getDispatchState() == DispatchPlanState.CANCELED) {
      LOGGER.info(
          "管理面调度计划已终态，跳过重复取消。plan id:{}，state:{}",
          dispatchPlan.getDispatchPlanId(),
          dispatchPlan.getDispatchState());
      respondCanceled(requestId, dispatchPlan);
      return;
    }
    LOGGER.info("\n\n------->管理面调度计划取消，停止推进<-------\n{}\n", dispatchPlan);
    // 管理面无数据手术（冻结/合并拆分只作用于业务面），取消即终结；未执行明细保持 WAIT 等待人工重试
    dispatchPlan.setDispatchState(DispatchPlanState.CANCELED);
    writer.addEvent(
        dispatchPlan.getDispatchPlanId(),
        AdminDispatchPlanLifeCycle.CANCELED,
        requestId,
        dispatchPlan);
    writer.announceDispatch(DispatchEventBroadcaster.ADMIN, dispatchPlan.getDispatchPlanId());
    respondCanceled(requestId, dispatchPlan);
  }

  private void respondCanceled(final long requestId, final AdminDispatchPlanRecord plan) {
    if (requestId <= 0) {
      return;
    }
    final var response = new AdminDispatchQueryResponseRecord().setDispatchPlan(plan);
    final AdminClusterMetaRecord clusterMeta = repositoryAdmin.getClusterMeta();
    if (clusterMeta != null) {
      response.setClusterMeta(clusterMeta);
    }
    writer.adResponse(AdminDispatchApiValueLifeCycle.CHANGE_CANCEL_RESPONSE, requestId, response);
  }

  @Override
  public AdminDispatchPlanLifeCycle valueLifeCycle() {
    return AdminDispatchPlanLifeCycle.CANCELING;
  }
}
