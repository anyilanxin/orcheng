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
package com.anyilanxin.orcheng.store.admin.modules.business.applier.dispatchplan.impl;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import com.anyilanxin.orcheng.store.admin.modules.business.applier.dispatchplan.BusinessDispatchPlanApplier;

/**
 * 业务面调度计划已执行事件应用器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchPlanExecutedApplierImpl implements BusinessDispatchPlanApplier {
  private final BusinessStore repositoryBusiness;

  public BusinessDispatchPlanExecutedApplierImpl(final SqliteAdminStore repository) {
    repositoryBusiness = repository.businessRepository();
  }

  @Override
  public void applyState(final long key, final BusinessDispatchPlanRecord recordValue) {
    // 执行阶段可能插入分片转移明细，需连同执行明细与 ORDER 索引一并落库
    repositoryBusiness.saveDispatchPlan(recordValue);
  }

  @Override
  public BusinessDispatchPlanLifeCycle lifeCycle() {
    return BusinessDispatchPlanLifeCycle.EXECUTED;
  }
}
