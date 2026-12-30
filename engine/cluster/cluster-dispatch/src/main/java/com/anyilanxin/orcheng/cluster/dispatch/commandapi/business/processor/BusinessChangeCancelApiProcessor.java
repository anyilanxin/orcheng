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
package com.anyilanxin.orcheng.cluster.dispatch.commandapi.business.processor;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.commandapi.business.AbstractBusinessApiProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.business.dispatch.BusinessChangeCancelRequestRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.commandapi.business.BusinessDispatchApiValueLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;

/**
 * 业务面变更取消 API 处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessChangeCancelApiProcessor
    extends AbstractBusinessApiProcessor<BusinessChangeCancelRequestRecord> {
  private final LogEventWriter writer;
  private final BusinessStore repositoryBusiness;

  public BusinessChangeCancelApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final SqliteAdminStore repository = writer.getRepository();
    repositoryBusiness = repository.businessRepository();
  }

  @Override
  public void processRecord(final AdminLogRecord<BusinessChangeCancelRequestRecord> record) {
    final BusinessClusterMetaRecord clusterMeta = repositoryBusiness.getClusterMeta();
    if (clusterMeta == null) {
      writer.adErrorResponse(record.getRequestId(), -1, "集群未初始化，无法调度");
      return;
    }
    final BusinessDispatchPlanRecord activePlan = repositoryBusiness.getDispatchPlan(-1);
    if (activePlan == null
        || activePlan.getDispatchState() == DispatchPlanState.SUCCEED
        || activePlan.getDispatchState() == DispatchPlanState.FAILED
        || activePlan.getDispatchState() == DispatchPlanState.CANCELED) {
      writer.adErrorResponse(record.getRequestId(), -1, "当前无活跃未终态的业务面调度计划可取消");
      return;
    }
    writer.addCommand(
        activePlan.getDispatchPlanId(),
        BusinessDispatchPlanLifeCycle.CANCELING,
        record.getRequestId(),
        activePlan);
  }

  @Override
  public BusinessDispatchApiValueLifeCycle valueLifeCycle() {
    return BusinessDispatchApiValueLifeCycle.CHANGE_CANCEL_REQUEST;
  }
}
