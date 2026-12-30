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
package com.anyilanxin.orcheng.store.admin.modules.business.entity;

import lombok.Data;

/**
 * business_dispatch_plan_execution 表行实体（属性=数据库列；in_order 为串行队列位；枚举以 String 表示）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@Data
public class BusinessDispatchPlanExecutionEntity {
  private long dispatchPlanId = -1;
  private long dispatchPlanExecutionId = -1;
  private boolean inOrder;
  private int executionOrder = -1;
  private byte[] planData;
  private long dispatchStartTime = -1;
  private long dispatchEndTime = -1;
  private String dispatchExecutionState;
  private String dispatchMessage = "";
  private String dispatchMemberId = "";
  private long dueDate = -1;
  private String partitionType;
  private String executionType;
  private String executionMemberId = "";
  private String dispatchPlanType;
  private long dispatchRemaining = -1;
}
