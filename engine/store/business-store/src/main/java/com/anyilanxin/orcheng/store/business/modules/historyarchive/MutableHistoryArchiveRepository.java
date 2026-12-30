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
package com.anyilanxin.orcheng.store.business.modules.historyarchive;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;

/**
 * 历史归档域可写仓储接口：各实体终态事件应用时的归档写入口与清理入口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface MutableHistoryArchiveRepository extends ImmutableHistoryArchiveRepository {

  /** 归档流程实例终态记录。 */
  void saveProcessInstance(final long processInstanceId, final ProcessInstanceRecord record);

  /** 归档活动实例终态记录。 */
  void saveActivityInstance(final long processInstanceId, final ActivityInstanceRecord record);

  /** 归档用户任务终态记录（同步维护实例-任务清理关联索引）。 */
  void saveUserTask(final long processInstanceId, final UserTaskRecord record);

  /** 归档变量快照（按作用域 id 独立存储，与活跃 VARIABLE 列族同构）。 */
  void saveVariable(final VariableRecord record);

  /**
   * 原子删除某实例的全部归档行（流程实例 + 活动实例 + 用户任务及关联 + 实例/活动/任务作用域变量）。 到期清理或用户手动清空触发时在单事件事务内执行，幂等：归档行不存在时空转无害。
   *
   * @param processInstanceId 流程实例 id
   */
  void deleteByInstance(final long processInstanceId);
}
