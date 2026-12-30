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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.message.MutableMessageEventRepository;
import java.util.List;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;

/**
 * {@link MessageSubscriptionPageProcessor} 单元测试：start/activity 分流、过滤语义、游标分页与 limit 校验。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class MessageSubscriptionPageProcessorTest {

  private final MessageSubscriptionPageProcessor processor = new MessageSubscriptionPageProcessor();

  @Test
  void shouldRouteStartEventAndIgnoreCorrelationKeyFilter() {
    final var repo = mock(BusinessRepository.class);
    final var msgRepo = mock(MutableMessageEventRepository.class);
    when(repo.messageEventRepository()).thenReturn(msgRepo);
    stubStartScan(
        msgRepo,
        List.of(
            record(30L, MessageSubscriptionType.PROCESS_START_EVENT, "order", "", "proc-a", "t1"),
            record(20L, MessageSubscriptionType.PROCESS_START_EVENT, "order", "", "proc-b", "t1"),
            record(10L, MessageSubscriptionType.PROCESS_START_EVENT, "order", "", "proc-a", "t2")));

    assertEquals(QueryTypes.MESSAGE_SUBSCRIPTION_PAGE, processor.type());
    final var page =
        (MessageSubscriptionPageVo)
            processor.process(
                repo,
                new MessageSubscriptionQueryVo(
                    1, true, 0, 10, "order", "ignored-key", "proc-a", "t1"));

    verify(msgRepo).whileStartRecordReverse(anyLong(), any());
    verify(msgRepo, never()).whileActivityRecordReverse(anyLong(), any());
    assertEquals(List.of(30L), page.rows().stream().map(MessageSubscriptionPageVo.Row::id).toList());
    assertNull(page.nextCursor());
  }

  @Test
  void shouldRouteActivityFilterCorrelationKeyAndPaginateWithNextCursor() {
    final var repo = mock(BusinessRepository.class);
    final var msgRepo = mock(MutableMessageEventRepository.class);
    when(repo.messageEventRepository()).thenReturn(msgRepo);
    stubActivityScan(
        msgRepo,
        List.of(
            record(50L, MessageSubscriptionType.ACTIVITY, "paid", "k-1", "proc-a", "t1"),
            record(40L, MessageSubscriptionType.BOUNDARY_EVENT, "paid", "k-2", "proc-a", "t1"),
            record(30L, MessageSubscriptionType.ACTIVITY, "paid", "k-1", "proc-a", "t1"),
            record(20L, MessageSubscriptionType.ACTIVITY, "paid", "k-1", "proc-a", "t1")));

    final var page1 =
        (MessageSubscriptionPageVo)
            processor.process(
                repo, new MessageSubscriptionQueryVo(2, false, 0, 2, "paid", "k-1", null, "t1"));

    verify(msgRepo).whileActivityRecordReverse(eq(0L), any());
    verify(msgRepo, never()).whileStartRecordReverse(anyLong(), any());
    assertEquals(
        List.of(50L, 30L), page1.rows().stream().map(MessageSubscriptionPageVo.Row::id).toList());
    assertEquals(30L, page1.nextCursor());

    final var page2 =
        (MessageSubscriptionPageVo)
            processor.process(
                repo, new MessageSubscriptionQueryVo(2, false, 30L, 2, "paid", "k-1", null, "t1"));
    assertEquals(
        List.of(20L), page2.rows().stream().map(MessageSubscriptionPageVo.Row::id).toList());
    assertNull(page2.nextCursor());
  }

  @Test
  void shouldRejectInvalidLimits() {
    final var repo = mock(BusinessRepository.class);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new MessageSubscriptionQueryVo(1, true, 0, -1, null, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new MessageSubscriptionQueryVo(1, true, 0, 201, null, null, null, null)));
  }

  @SuppressWarnings("unchecked")
  private static void stubStartScan(
      final MutableMessageEventRepository repo, final List<MessageSubscriptionRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, MessageSubscriptionRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getMessageSubscriptionId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getMessageSubscriptionId(), r))) {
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
      final MutableMessageEventRepository repo, final List<MessageSubscriptionRecord> records) {
    doAnswer(
            inv -> {
              final long afterId = inv.getArgument(0);
              final BiFunction<Long, MessageSubscriptionRecord, Boolean> cb = inv.getArgument(1);
              for (final var r : records) {
                if (afterId > 0 && r.getMessageSubscriptionId() >= afterId) {
                  continue;
                }
                if (!Boolean.TRUE.equals(cb.apply(r.getMessageSubscriptionId(), r))) {
                  break;
                }
              }
              return null;
            })
        .when(repo)
        .whileActivityRecordReverse(anyLong(), any());
  }

  private static MessageSubscriptionRecord record(
      final long id,
      final MessageSubscriptionType type,
      final String name,
      final String correlationKey,
      final String definitionKey,
      final String tenantId) {
    return new MessageSubscriptionRecord()
        .setMessageSubscriptionId(id)
        .setMessageType(type)
        .setMessageName(name)
        .setCorrelationKey(correlationKey)
        .setProcessDefinitionKey(definitionKey)
        .setTenantId(tenantId);
  }
}
