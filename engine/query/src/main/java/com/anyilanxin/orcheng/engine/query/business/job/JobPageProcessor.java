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
package com.anyilanxin.orcheng.engine.query.business.job;

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * job 分页查询处理器（显式分区）：只查活跃 job 列族（job 终态即删活跃行），job id 降序 cursor 续扫满页即停； 值级过滤（状态/类型/锁定
 * worker/租户）在遍历内做。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class JobPageProcessor implements QueryProcessor<JobQueryVo> {

  @Override
  public String type() {
    return QueryTypes.JOB_PAGE;
  }

  @Override
  public Class<JobQueryVo> requestType() {
    return JobQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final JobQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final JobState state = parseStateFilter(query.state());
    final List<JobPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastMatchedId = {0};
    final long[] lastScannedId = {0};
    final boolean[] more = {false};
    final boolean[] scanCapped = {false};
    final int[] scanned = {0};
    repository
        .jobRepository()
        .whileRecordReverse(
            query.afterJobId(),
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
    return new JobPageVo(
        rows, more[0] ? (scanCapped[0] ? lastScannedId[0] : lastMatchedId[0]) : null);
  }

  private static JobState parseStateFilter(final String state) {
    return state == null || state.isBlank() ? null : JobState.valueOf(state.trim());
  }

  private static boolean matches(
      final JobQueryVo query, final JobState state, final JobRecord record) {
    return (state == null || record.getState() == state)
        && matchesFilter(query.jobType(), record.getJobType())
        && matchesFilter(query.lockOwner(), record.getLockOwner())
        && matchesFilter(query.tenantId(), record.getTenantId());
  }

  private static JobPageVo.Row toRow(final long id, final JobRecord record) {
    return new JobPageVo.Row(
        id,
        record.getJobType(),
        record.getState().name(),
        record.getRetries(),
        record.getDueDate(),
        record.getLockExpireTime(),
        record.getLockOwner(),
        record.getProcessInstanceId(),
        record.getActivityDefinitionKey(),
        record.getStartTime(),
        record.getDeniedReason(),
        record.getTenantId());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
