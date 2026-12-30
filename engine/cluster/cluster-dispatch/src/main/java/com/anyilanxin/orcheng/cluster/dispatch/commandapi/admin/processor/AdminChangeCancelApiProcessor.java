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
package com.anyilanxin.orcheng.cluster.dispatch.commandapi.admin.processor;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.commandapi.admin.AbstractAdminApiProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.admin.dispatch.AdminChangeCancelRequestRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.commandapi.admin.AdminDispatchApiValueLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;

/**
 * 管理面变更取消 API 处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class AdminChangeCancelApiProcessor
    extends AbstractAdminApiProcessor<AdminChangeCancelRequestRecord> {
  private final LogEventWriter writer;
  private final AdminDomainStore repositoryAdmin;

  public AdminChangeCancelApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final SqliteAdminStore repository = writer.getRepository();
    repositoryAdmin = repository.adminRepository();
  }

  @Override
  public void processRecord(final AdminLogRecord<AdminChangeCancelRequestRecord> record) {
    final AdminClusterMetaRecord clusterMeta = repositoryAdmin.getClusterMeta();
    if (clusterMeta == null) {
      writer.adErrorResponse(record.getRequestId(), -1, "集群未初始化，无法调度");
      return;
    }
    final AdminDispatchPlanRecord activePlan = repositoryAdmin.getDispatchPlan();
    if (activePlan == null
        || activePlan.getDispatchState() == DispatchPlanState.SUCCEED
        || activePlan.getDispatchState() == DispatchPlanState.FAILED
        || activePlan.getDispatchState() == DispatchPlanState.CANCELED) {
      writer.adErrorResponse(record.getRequestId(), -1, "当前无活跃未终态的管理面调度计划可取消");
      return;
    }
    writer.addCommand(
        activePlan.getDispatchPlanId(),
        AdminDispatchPlanLifeCycle.CANCELING,
        record.getRequestId(),
        activePlan);
  }

  @Override
  public AdminDispatchApiValueLifeCycle valueLifeCycle() {
    return AdminDispatchApiValueLifeCycle.CHANGE_CANCEL_REQUEST;
  }
}
