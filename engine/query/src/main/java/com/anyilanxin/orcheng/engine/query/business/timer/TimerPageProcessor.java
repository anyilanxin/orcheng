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
package com.anyilanxin.orcheng.engine.query.business.timer;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;

/**
 * 定时器分页查询处理器（显式业务分区）：按 {@code startEvent} 分流 {@code START_EVENT_TIMER} 与 {@code TIMER}， 按定时器 ID
 * 降序游标续扫，满页多探一条判定 {@code nextCursor}；行内回填 {@code partitionId} 与 {@code Protocol.decodeShardId(id)}
 * 供跨分片代理排查。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class TimerPageProcessor implements QueryProcessor<TimerQueryVo> {

  @Override
  public String type() {
    return QueryTypes.TIMER_PAGE;
  }

  @Override
  public Class<TimerQueryVo> requestType() {
    return TimerQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final TimerQueryVo query) {
    if (query.partitionId() <= 0) {
      throw new IllegalArgumentException("partitionId 必须为正整数: " + query.partitionId());
    }
    final int limit = QueryLimits.normalize(query.limit());
    final TimerState stateFilter = parseStateFilter(query.state());
    final BpmnCatchEventElement.TimerProperties.TimerType timerTypeFilter =
        parseTimerTypeFilter(query.timerType());
    final TimerElementType elementTypeFilter = parseElementTypeFilter(query.elementType());
    final List<TimerPageVo.Row> rows = new ArrayList<>(limit);
    final long[] lastId = {0};
    final boolean[] more = {false};
    final BiFunction<Long, TimerEventRecord, Boolean> visitor =
        (id, record) -> {
          if (matches(query, stateFilter, timerTypeFilter, elementTypeFilter, record)) {
            if (rows.size() == limit) {
              more[0] = true;
              return false;
            }
            rows.add(toRow(id, query.partitionId(), record));
            lastId[0] = id;
          }
          return true;
        };
    if (query.startEvent()) {
      repository.timerEventRepository().whileStartRecordReverse(query.afterId(), visitor);
    } else {
      repository.timerEventRepository().whileActivityRecordReverse(query.afterId(), visitor);
    }
    return new TimerPageVo(rows, more[0] ? lastId[0] : null);
  }

  private static TimerState parseStateFilter(final String state) {
    if (state == null || state.isBlank()) {
      return null;
    }
    final TimerState parsed = TimerState.valueOf(state.trim());
    if (parsed == TimerState.UNKNOW) {
      throw new IllegalArgumentException("非法定时器状态: " + state);
    }
    return parsed;
  }

  private static BpmnCatchEventElement.TimerProperties.TimerType parseTimerTypeFilter(
      final String timerType) {
    if (timerType == null || timerType.isBlank()) {
      return null;
    }
    return BpmnCatchEventElement.TimerProperties.TimerType.valueOf(timerType.trim());
  }

  private static TimerElementType parseElementTypeFilter(final String elementType) {
    if (elementType == null || elementType.isBlank()) {
      return null;
    }
    final TimerElementType parsed = TimerElementType.valueOf(elementType.trim());
    if (parsed == TimerElementType.UNKNOW) {
      throw new IllegalArgumentException("非法定时器元素类型: " + elementType);
    }
    return parsed;
  }

  private static boolean matches(
      final TimerQueryVo query,
      final TimerState stateFilter,
      final BpmnCatchEventElement.TimerProperties.TimerType timerTypeFilter,
      final TimerElementType elementTypeFilter,
      final TimerEventRecord record) {
    return (stateFilter == null || record.getState() == stateFilter)
        && (timerTypeFilter == null
            || Objects.equals(timerTypeFilter.name(), record.getTimerType()))
        && (elementTypeFilter == null || record.getTimerElementType() == elementTypeFilter)
        && matchesFilter(query.definitionKey(), record.getProcessDefinitionKey())
        && matchesFilter(query.tenantId(), record.getTenantId());
  }

  private static TimerPageVo.Row toRow(
      final long id, final int partitionId, final TimerEventRecord record) {
    return new TimerPageVo.Row(
        id,
        partitionId,
        Protocol.decodeShardId(id),
        record.getTimerElementType() == null ? null : record.getTimerElementType().name(),
        record.getTimerType(),
        record.getTimerContent(),
        record.getDueDate(),
        record.getRepetitions(),
        record.getState() == null ? null : record.getState().name(),
        record.isInterrupting(),
        record.getProcessDefinitionId(),
        record.getProcessDefinitionKey(),
        record.getProcessInstanceId(),
        record.getActivityDefinitionKey(),
        record.getActivityInstanceId(),
        record.getStartTime(),
        record.getTenantId());
  }

  private static boolean matchesFilter(final String filter, final String actual) {
    return filter == null || filter.isBlank() || Objects.equals(filter.trim(), actual);
  }
}
