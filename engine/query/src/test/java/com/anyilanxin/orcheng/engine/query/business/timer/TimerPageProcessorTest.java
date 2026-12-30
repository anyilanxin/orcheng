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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.MutableTimerEventRepository;
import java.util.List;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;

/**
 * {@link TimerPageProcessor} 单元测试：start/activity 分流、partitionId/shardId 回填、 枚举校验（含 DATE/DURATION/CYCLE
 * 与拒绝 UNKNOW）、过滤与游标分页。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class TimerPageProcessorTest {

  private final TimerPageProcessor processor = new TimerPageProcessor();

  @Test
  void shouldPopulatePartitionAndOriginShardIncludingProxiedShard() {
    final var repo = mock(BusinessRepository.class);
    final var timerRepo = mock(MutableTimerEventRepository.class);
    when(repo.timerEventRepository()).thenReturn(timerRepo);

    final long idLocal = Protocol.encodeShardId(2, 100L);
    final long idProxied = Protocol.encodeShardId(5, 200L);
    stubStartScan(
        timerRepo,
        List.of(
            record(
                idProxied,
                TimerElementType.PROCESS_START_EVENT,
                TimerState.CREATED,
                "CYCLE",
                "R/PT1M",
                "proc-a",
                "t1"),
            record(
                idLocal,
                TimerElementType.PROCESS_START_EVENT,
                TimerState.CREATED,
                "DATE",
                "2027-01-01T00:00:00Z",
                "proc-b",
                "t1")));

    assertEquals(QueryTypes.TIMER_PAGE, processor.type());
    final var page =
        (TimerPageVo)
            processor.process(
                repo, new TimerQueryVo(2, true, 0, 10, "CREATED", "CYCLE", null, "proc-a", "t1"));

    verify(timerRepo).whileStartRecordReverse(eq(0L), any());
    verify(timerRepo, never()).whileActivityRecordReverse(anyLong(), any());
    assertEquals(1, page.rows().size());
    final var row = page.rows().get(0);
    assertEquals(idProxied, row.id());
    assertEquals(2, row.partitionId());
    assertEquals(5, row.shardId());
    assertEquals("CYCLE", row.timerType());
    assertNull(page.nextCursor());
  }

  @Test
  void shouldFilterActivityTimersAndPaginate() {
    final var repo = mock(BusinessRepository.class);
    final var timerRepo = mock(MutableTimerEventRepository.class);
    when(repo.timerEventRepository()).thenReturn(timerRepo);

    final long id3 = Protocol.encodeShardId(2, 30L);
    final long id2 = Protocol.encodeShardId(2, 20L);
    final long id1 = Protocol.encodeShardId(2, 10L);
    stubActivityScan(
        timerRepo,
        List.of(
            record(
                id3,
                TimerElementType.BOUNDARY_EVENT,
                TimerState.CREATED,
                "DURATION",
                "PT5M",
                "proc-a",
                "t1"),
            record(
                id2,
                TimerElementType.ACTIVITY,
                TimerState.CREATED,
                "DURATION",
                "PT5M",
                "proc-a",
                "t1"),
            record(
                id1,
                TimerElementType.BOUNDARY_EVENT,
                TimerState.CREATED,
                "DURATION",
                "PT10M",
                "proc-a",
                "t1")));

    final var page1 =
        (TimerPageVo)
            processor.process(
                repo,
                new TimerQueryVo(
                    2, false, 0, 1, "CREATED", "DURATION", "BOUNDARY_EVENT", null, null));
    assertEquals(List.of(id3), page1.rows().stream().map(TimerPageVo.Row::id).toList());
    assertEquals(id3, page1.nextCursor());

    final var page2 =
        (TimerPageVo)
            processor.process(
                repo,
                new TimerQueryVo(
                    2, false, id3, 1, "CREATED", "DURATION", "BOUNDARY_EVENT", null, null));
    assertEquals(List.of(id1), page2.rows().stream().map(TimerPageVo.Row::id).toList());
    assertNull(page2.nextCursor());
  }

  @Test
  void shouldRejectInvalidPartitionAndEnumFilters() {
    final var repo = mock(BusinessRepository.class);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(repo, new TimerQueryVo(0, true, 0, 10, null, null, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(-1, false, 0, 10, null, null, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 10, "UNKNOW", null, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 10, "BOGUS", null, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 10, null, "TIME_DATE", null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 10, null, null, "UNKNOW", null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 10, null, null, "INVALID", null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new TimerQueryVo(1, true, 0, 201, null, null, null, null, null)));
  }

  @SuppressWarnings("unchecked")
  private static void stubStartScan(
      final MutableTimerEventRepository repo, final List<TimerEventRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, TimerEventRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getTimerId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getTimerId(), r))) {
                  break;
                }
              }
              return null;
            })
        .when(repo)
        .whileStartRecordReverse(anyLong(), any());
  }

  @SuppressWarnings("unchecked")
  private static void stubActivityScan(
      final MutableTimerEventRepository repo, final List<TimerEventRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, TimerEventRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getTimerId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getTimerId(), r))) {
                  break;
                }
              }
              return null;
            })
        .when(repo)
        .whileActivityRecordReverse(anyLong(), any());
  }

  private static TimerEventRecord record(
      final long id,
      final TimerElementType elementType,
      final TimerState state,
      final String timerType,
      final String content,
      final String definitionKey,
      final String tenantId) {
    return new TimerEventRecord()
        .setTimerId(id)
        .setTimerElementType(elementType)
        .setState(state)
        .setTimerType(timerType)
        .setTimerContent(content)
        .setDueDate(1_700_000_000_000L)
        .setRepetitions(-1)
        .setProcessDefinitionKey(definitionKey)
        .setTenantId(tenantId);
  }
}
