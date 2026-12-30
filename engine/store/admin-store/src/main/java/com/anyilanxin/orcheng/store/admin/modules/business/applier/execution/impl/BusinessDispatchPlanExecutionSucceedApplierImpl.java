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
package com.anyilanxin.orcheng.store.admin.modules.business.applier.execution.impl;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.business.applier.execution.BusinessDispatchPlanExecutionApplier;

/**
 * 业务面调度执行明细成功事件应用器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchPlanExecutionSucceedApplierImpl
    implements BusinessDispatchPlanExecutionApplier {
  private final BusinessStore repositoryBusiness;

  public BusinessDispatchPlanExecutionSucceedApplierImpl(final SqliteAdminStore repository) {
    repositoryBusiness = repository.businessRepository();
  }

  @Override
  public void applyState(final long key, final BusinessDispatchPlanExecutionRecord recordValue) {
    repositoryBusiness.dispatchPlanExecutionSuccess(key, recordValue);
  }

  @Override
  public BusinessDispatchPlanExecutionLifeCycle lifeCycle() {
    return BusinessDispatchPlanExecutionLifeCycle.SUCCEED;
  }
}
