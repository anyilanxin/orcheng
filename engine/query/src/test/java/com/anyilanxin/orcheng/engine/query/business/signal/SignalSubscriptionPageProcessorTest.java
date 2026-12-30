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
package com.anyilanxin.orcheng.engine.query.business.signal;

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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.MutableSignalEventRepository;
import java.util.List;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;

/**
 * {@link SignalSubscriptionPageProcessor} 单元测试：start/activity 分流、值级过滤、游标分页与 limit 校验。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class SignalSubscriptionPageProcessorTest {

  private final SignalSubscriptionPageProcessor processor = new SignalSubscriptionPageProcessor();

  @Test
  void shouldRouteStartEventAndFilterFields() {
    final var repo = mock(BusinessRepository.class);
    final var sigRepo = mock(MutableSignalEventRepository.class);
    when(repo.signalEventRepository()).thenReturn(sigRepo);
    stubStartScan(
        sigRepo,
        List.of(
            record(30L, SignalSubscriptionType.PROCESS_START_EVENT, "sig-a", "proc-1", "t1"),
            record(20L, SignalSubscriptionType.PROCESS_START_EVENT, "sig-b", "proc-1", "t1"),
            record(10L, SignalSubscriptionType.PROCESS_START_EVENT, "sig-a", "proc-2", "t1")));

    assertEquals(QueryTypes.SIGNAL_SUBSCRIPTION_PAGE, processor.type());
    final var page =
        (SignalSubscriptionPageVo)
            processor.process(
                repo, new SignalSubscriptionQueryVo(1, true, 0, 10, "sig-a", "proc-1", "t1"));

    verify(sigRepo).whileStartRecordReverse(anyLong(), any());
    verify(sigRepo, never()).whileActivityRecordReverse(anyLong(), any());
    assertEquals(List.of(30L), page.rows().stream().map(SignalSubscriptionPageVo.Row::id).toList());
    assertNull(page.nextCursor());
  }

  @Test
  void shouldRouteActivityAndPaginateWithNextCursor() {
    final var repo = mock(BusinessRepository.class);
    final var sigRepo = mock(MutableSignalEventRepository.class);
    when(repo.signalEventRepository()).thenReturn(sigRepo);
    stubActivityScan(
        sigRepo,
        List.of(
            record(50L, SignalSubscriptionType.ACTIVITY, "sig-x", "proc-1", "t1"),
            record(40L, SignalSubscriptionType.BOUNDARY_EVENT, "sig-x", "proc-1", "t1"),
            record(30L, SignalSubscriptionType.ACTIVITY, "sig-x", "proc-1", "t1")));

    final var page1 =
        (SignalSubscriptionPageVo)
            processor.process(
                repo, new SignalSubscriptionQueryVo(2, false, 0, 2, "sig-x", null, null));
    verify(sigRepo).whileActivityRecordReverse(eq(0L), any());
    verify(sigRepo, never()).whileStartRecordReverse(anyLong(), any());
    assertEquals(
        List.of(50L, 40L), page1.rows().stream().map(SignalSubscriptionPageVo.Row::id).toList());
    assertEquals(40L, page1.nextCursor());

    final var page2 =
        (SignalSubscriptionPageVo)
            processor.process(
                repo, new SignalSubscriptionQueryVo(2, false, 40L, 2, "sig-x", null, null));
    assertEquals(
        List.of(30L), page2.rows().stream().map(SignalSubscriptionPageVo.Row::id).toList());
    assertNull(page2.nextCursor());
  }

  @Test
  void shouldRejectInvalidLimits() {
    final var repo = mock(BusinessRepository.class);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new SignalSubscriptionQueryVo(1, true, 0, -1, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new SignalSubscriptionQueryVo(1, true, 0, 201, null, null, null)));
  }

  @SuppressWarnings("unchecked")
  private static void stubStartScan(
      final MutableSignalEventRepository repo, final List<SignalSubscriptionRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, SignalSubscriptionRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getSignalSubscriptionId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getSignalSubscriptionId(), r))) {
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
      final MutableSignalEventRepository repo, final List<SignalSubscriptionRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, SignalSubscriptionRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getSignalSubscriptionId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getSignalSubscriptionId(), r))) {
                  break;
                }
              }
              return null;
            })
        .when(repo)
        .whileActivityRecordReverse(anyLong(), any());
  }

  private static SignalSubscriptionRecord record(
      final long id,
      final SignalSubscriptionType type,
      final String name,
      final String definitionKey,
      final String tenantId) {
    return new SignalSubscriptionRecord()
        .setSignalSubscriptionId(id)
        .setSignalType(type)
        .setSignalName(name)
        .setProcessDefinitionKey(definitionKey)
        .setTenantId(tenantId);
  }
}
