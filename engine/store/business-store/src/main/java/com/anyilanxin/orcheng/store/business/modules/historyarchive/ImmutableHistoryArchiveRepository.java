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
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

/**
 * 历史归档域只读仓储接口。
 *
 * <p>归档行 value 为终态事件 Record 的透传编码帧，按流程实例 / 用户任务 / 活动实例 / 变量分列族存储。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableHistoryArchiveRepository extends ShardDataSplit {

  /**
   * 升序遍历已完结流程实例行（存储键为实例 id 按位取反，升序即实例 id 降序）。 startAfterInstanceId 为分页游标（0 从最大实例 id 开始，迭代从严格小于它的 id
   * 起步）；callback 返回 false 时停止迭代。
   *
   * <p>注意：callback 接收的 Record 是仓储内部复用缓冲，跨迭代步会被覆写，callback 内应完成字段提取或自行 copy()。
   */
  void whileInstanceReverse(
      final long startAfterInstanceId,
      final BiFunction<Long, ProcessInstanceRecord, Boolean> callback);

  /**
   * 查询单个已完结流程实例的终态记录。
   *
   * @param processInstanceId 流程实例 id
   * @return 归档存在时返回终态记录（复用缓冲），否则返回 null
   */
  ProcessInstanceRecord getProcessInstance(final long processInstanceId);

  /**
   * 升序遍历已完结用户任务行（存储键为任务 id 按位取反，升序即任务 id 降序）。 startAfterTaskId 为分页游标（0 从最大任务 id 开始，迭代从严格小于它的 id
   * 起步）；callback 返回 false 时停止迭代。
   *
   * <p>注意：callback 接收的 Record 是仓储内部复用缓冲，跨迭代步会被覆写，callback 内应完成字段提取或自行 copy()。
   */
  void whileUserTaskReverse(
      final long startAfterTaskId, final BiFunction<Long, UserTaskRecord, Boolean> callback);

  /**
   * 查询单个已完结用户任务的终态记录。
   *
   * @param taskId 用户任务 id
   * @return 归档存在时返回终态记录（复用缓冲），否则返回 null
   */
  UserTaskRecord getUserTask(final long taskId);

  /**
   * 按作用域 id 点查归档变量快照（支持流程实例 / 活动实例 / 用户任务等任意作用域）。
   *
   * @param scopeId 作用域 id
   * @return 归档存在时返回变量记录（复用缓冲），否则返回 null
   */
  VariableRecord getVariable(final long scopeId);

  /**
   * 遍历某实例归档的全部活动实例行。
   *
   * <p>注意：consumer 接收的 Record 是仓储内部复用缓冲，跨迭代步会被覆写。
   */
  void forEachActivityInstance(
      final long processInstanceId, final BiConsumer<Long, ActivityInstanceRecord> consumer);

  /**
   * 遍历某实例归档的全部用户任务行（含加签任务）。
   *
   * <p>注意：consumer 接收的 Record 是仓储内部复用缓冲，跨迭代步会被覆写。
   */
  void forEachUserTask(
      final long processInstanceId, final BiConsumer<Long, UserTaskRecord> consumer);

  /**
   * 遍历某实例归档的全部变量快照行（实例级 + 该实例已归档活动与任务作用域）。
   *
   * <p>注意：consumer 接收的 Record 是仓储内部复用缓冲，跨迭代步会被覆写。
   */
  void forEachVariable(
      final long processInstanceId, final BiConsumer<Long, VariableRecord> consumer);
}
