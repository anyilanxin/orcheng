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
package com.anyilanxin.orcheng.engine.query.business.compensation;

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** 补偿订阅分页查询处理器：扫描本地补偿订阅列族，按订阅 ID 降序游标续扫。 */
public final class CompensationSubscriptionPageProcessor
    implements QueryProcessor<CompensationSubscriptionQueryVo> {

  @Override
  public String type() {
    return QueryTypes.COMPENSATION_SUBSCRIPTION_PAGE;
  }

  @Override
  public Class<CompensationSubscriptionQueryVo> requestType() {
    return CompensationSubscriptionQueryVo.class;
  }

  @Override
  public Object process(
      final BusinessRepository repository, final CompensationSubscriptionQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final List<CompensationSubscriptionPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastId = {0};
    final boolean[] more = {false};
    repository
        .compensationEventRepository()
        .whileRecordReverse(
            query.afterId(),
            (id, record) -> {
              if (matches(query, record)) {
                if (rows.size() == limit) {
                  more[0] = true;
                  return false;
                }
                rows.add(toRow(id, record));
                lastId[0] = id;
              }
              return true;
            });
    return new CompensationSubscriptionPageVo(rows, more[0] ? lastId[0] : null);
  }

  private static boolean matches(
      final CompensationSubscriptionQueryVo query, final CompensationSubscriptionRecord record) {
    final String actualHandlerType =
        record.getHandlerType() == null ? null : record.getHandlerType().name();
    return (query.processInstanceId() <= 0
            || record.getProcessInstanceId() == query.processInstanceId())
        && (query.scopeActivityInstanceId() <= 0
            || record.getScopeActivityInstanceId() == query.scopeActivityInstanceId())
        && matchesFilter(
            query.compensableActivityDefinitionKey(), record.getCompensableActivityDefinitionKey())
        && matchesFilter(query.handlerType(), actualHandlerType)
        && matchesFilter(query.tenantId(), record.getTenantId());
  }

  private static CompensationSubscriptionPageVo.Row toRow(
      final long id, final CompensationSubscriptionRecord record) {
    return new CompensationSubscriptionPageVo.Row(
        id,
        record.getProcessInstanceId(),
        record.getProcessDefinitionId(),
        record.getProcessDefinitionKey(),
        record.getScopeActivityInstanceId(),
        record.getCompensableActivityInstanceId(),
        record.getCompensableActivityDefinitionKey(),
        record.getCompensationHandlerId(),
        record.getHandlerType() == null ? null : record.getHandlerType().name(),
        record.getThrowActivityInstanceId(),
        record.getCompensationActivityInstanceId(),
        record.getCompletionSeq(),
        record.isWaitForCompletion(),
        record.isCancelRollback(),
        record.getState() == null ? null : record.getState().name(),
        record.getTenantId());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
