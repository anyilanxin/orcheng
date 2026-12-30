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
package com.anyilanxin.orcheng.engine.bpmn.command.timer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** {@link TimerMutationInbox} 无锁 SPSC 环与溢出冷层水位兜底测试。 */
class TimerMutationInboxTest {

  @Test
  void shouldPreserveCreateCancelOrderAndHandleOverflowSafely() {
    final var inbox = new TimerMutationInbox(4);
    assertTrue(inbox.offerCreate(1, 100));
    assertTrue(inbox.offerCancel(1));
    assertTrue(inbox.offerCreate(2, 200));
    assertTrue(inbox.offerCreate(3, 150));
    // 环已满：CREATE 自动压低 overflowColdFloor，CANCEL 静默丢弃
    assertFalse(inbox.offerCreate(4, 90));
    assertFalse(inbox.offerCreate(5, 300));
    assertFalse(inbox.offerCancel(2));

    final List<String> events = new ArrayList<>();
    final long overflowFloor =
        inbox.drain(
            new TimerMutationInbox.MutationConsumer() {
              @Override
              public void onCreate(final long timerId, final long dueDate) {
                events.add("C:" + timerId + "@" + dueDate);
              }

              @Override
              public void onCancel(final long timerId) {
                events.add("X:" + timerId);
              }
            });

    assertEquals(List.of("C:1@100", "X:1", "C:2@200", "C:3@150"), events);
    assertEquals(90L, overflowFloor);
    // 再次排空返回 Long.MAX_VALUE 表示无溢出
    assertEquals(Long.MAX_VALUE, inbox.drain(new TimerMutationInbox.MutationConsumer() {
      @Override
      public void onCreate(final long timerId, final long dueDate) {}

      @Override
      public void onCancel(final long timerId) {}
    }));
  }

  @Test
  void shouldRouteNegativeOrSentinelDueDateToColdFloor() {
    final var inbox = new TimerMutationInbox(4);
    assertFalse(inbox.offerCreate(1, -1));
    assertFalse(inbox.offerCreate(2, TimerMutationInbox.CANCEL_OP));
    final long floor =
        inbox.drain(
            new TimerMutationInbox.MutationConsumer() {
              @Override
              public void onCreate(final long timerId, final long dueDate) {}

              @Override
              public void onCancel(final long timerId) {}
            });
    assertEquals(TimerMutationInbox.CANCEL_OP, floor);
  }
}
