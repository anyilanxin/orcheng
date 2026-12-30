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
package com.anyilanxin.orcheng.engine.query.business.usertask;

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 用户任务分页查询处理器（显式分区）：completed=true 读历史归档用户任务列族（任务 id 降序）、false 读活跃用户任务列族（任务 id 降序）， cursor
 * 续扫满页即停；值级过滤（状态/办理人/定义键/租户）在遍历内做。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class UserTaskPageProcessor implements QueryProcessor<UserTaskQueryVo> {

  @Override
  public String type() {
    return QueryTypes.USER_TASK_PAGE;
  }

  @Override
  public Class<UserTaskQueryVo> requestType() {
    return UserTaskQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final UserTaskQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final UserTaskState state = parseStateFilter(query.state());
    final List<UserTaskPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastMatchedId = {0};
    final long[] lastScannedId = {0};
    final boolean[] more = {false};
    final boolean[] scanCapped = {false};
    final int[] scanned = {0};
    if (query.completed()) {
      repository
          .historyArchiveRepository()
          .whileUserTaskReverse(
              query.afterTaskId(),
              (id, record) -> {
                if (scanned[0] >= QueryLimits.MAX_SCAN_ROWS) {
                  more[0] = true;
                  scanCapped[0] = true;
                  return false;
                }
                scanned[0]++;
                lastScannedId[0] = id;
                if (matches(query, state, record)) {
                  if (rows.size() == limit) {
                    more[0] = true;
                    return false;
                  }
                  rows.add(toRow(id, record));
                  lastMatchedId[0] = id;
                }
                return true;
              });
    } else {
      repository
          .userTaskRepository()
          .whileRecordReverse(
              query.afterTaskId(),
              (id, record) -> {
                if (scanned[0] >= QueryLimits.MAX_SCAN_ROWS) {
                  more[0] = true;
                  scanCapped[0] = true;
                  return false;
                }
                scanned[0]++;
                lastScannedId[0] = id;
                if (matches(query, state, record)) {
                  if (rows.size() == limit) {
                    more[0] = true;
                    return false;
                  }
                  rows.add(toRow(id, record));
                  lastMatchedId[0] = id;
                }
                return true;
              });
    }
    return new UserTaskPageVo(
        rows, more[0] ? (scanCapped[0] ? lastScannedId[0] : lastMatchedId[0]) : null);
  }

  private static UserTaskState parseStateFilter(final String state) {
    return state == null || state.isBlank() ? null : UserTaskState.valueOf(state.trim());
  }

  private static boolean matches(
      final UserTaskQueryVo query, final UserTaskState state, final UserTaskRecord record) {
    return (state == null || record.getState() == state)
        && matchesFilter(query.assignee(), record.getAssignee())
        && matchesFilter(query.definitionKey(), record.getProcessDefinitionKey())
        && matchesFilter(query.tenantId(), record.getTenantId());
  }

  private static UserTaskPageVo.Row toRow(final long id, final UserTaskRecord record) {
    return new UserTaskPageVo.Row(
        id,
        record.getProcessInstanceId(),
        record.getProcessDefinitionKey(),
        record.getTaskDefinitionKey(),
        record.getTaskDefinitionName(),
        record.getAssignee(),
        record.getOwner(),
        record.getState().name(),
        record.getPriority(),
        record.getDueDate(),
        record.getFollowUpDate(),
        record.getStartTime(),
        record.getEndTime(),
        record.getTenantId());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
