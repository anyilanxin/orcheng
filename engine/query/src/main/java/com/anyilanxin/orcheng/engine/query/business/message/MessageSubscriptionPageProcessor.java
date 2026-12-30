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
package com.anyilanxin.orcheng.engine.query.business.message;

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

/**
 * 消息订阅分页查询处理器：按 {@code startEvent} 分流开始事件全局列族与活动本地列族，按订阅 ID 降序游标续扫， 满页多探一条判定 {@code
 * nextCursor}，值级过滤在遍历内完成。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class MessageSubscriptionPageProcessor
    implements QueryProcessor<MessageSubscriptionQueryVo> {

  @Override
  public String type() {
    return QueryTypes.MESSAGE_SUBSCRIPTION_PAGE;
  }

  @Override
  public Class<MessageSubscriptionQueryVo> requestType() {
    return MessageSubscriptionQueryVo.class;
  }

  @Override
  public Object process(
      final BusinessRepository repository, final MessageSubscriptionQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final List<MessageSubscriptionPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastId = {0};
    final boolean[] more = {false};
    final BiFunction<Long, MessageSubscriptionRecord, Boolean> visitor =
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
        };
    if (query.startEvent()) {
      repository.messageEventRepository().whileStartRecordReverse(query.afterId(), visitor);
    } else {
      repository.messageEventRepository().whileActivityRecordReverse(query.afterId(), visitor);
    }
    return new MessageSubscriptionPageVo(rows, more[0] ? lastId[0] : null);
  }

  private static boolean matches(
      final MessageSubscriptionQueryVo query, final MessageSubscriptionRecord record) {
    return matchesFilter(query.messageName(), record.getMessageName())
        && (query.startEvent() || matchesFilter(query.correlationKey(), record.getCorrelationKey()))
        && matchesFilter(query.definitionKey(), record.getProcessDefinitionKey())
        && matchesFilter(query.tenantId(), record.getTenantId());
  }

  private static MessageSubscriptionPageVo.Row toRow(
      final long id, final MessageSubscriptionRecord record) {
    return new MessageSubscriptionPageVo.Row(
        id,
        record.getMessageName(),
        record.getMessageType() == null ? null : record.getMessageType().name(),
        record.getCorrelationKey(),
        record.isInterrupting(),
        record.getProcessDefinitionId(),
        record.getProcessDefinitionKey(),
        record.getProcessInstanceId(),
        record.getActivityDefinitionKey(),
        record.getActivityInstanceId(),
        record.getTenantId());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
