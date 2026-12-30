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

/** {@link HotTimerIndex} 原始最小堆与 O(log N) 精准摘除行为测试。 */
class HotTimerIndexTest {

  @Test
  void shouldPopInDueDateThenTimerIdOrderAndDeduplicate() {
    final var heap = new HotTimerIndex(16);
    assertTrue(heap.add(200, 10));
    assertTrue(heap.add(100, 20));
    assertTrue(heap.add(100, 5));
    assertTrue(heap.add(150, 15));
    // 幂等重复添加返回 false 且不改变堆大小
    assertFalse(heap.add(50, 20));
    assertEquals(4, heap.size());

    final List<Long> ids = new ArrayList<>();
    while (heap.popMin()) {
      ids.add(heap.lastPoppedTimerId());
    }
    assertEquals(List.of(5L, 20L, 15L, 10L), ids);
    assertTrue(heap.isEmpty());
  }

  @Test
  void shouldRemoveArbitraryEntriesWhilePreservingHeapOrder() {
    final var heap = new HotTimerIndex(16);
    heap.add(500, 5);
    heap.add(100, 1);
    heap.add(300, 3);
    heap.add(200, 2);
    heap.add(400, 4);
    heap.add(600, 6);

    assertTrue(heap.remove(1));
    assertTrue(heap.remove(4));
    assertTrue(heap.remove(6));
    assertFalse(heap.remove(999));
    assertEquals(3, heap.size());
    assertFalse(heap.contains(1));
    assertTrue(heap.contains(2));

    final List<Long> remaining = new ArrayList<>();
    while (heap.popMin()) {
      remaining.add(heap.lastPoppedTimerId());
    }
    assertEquals(List.of(2L, 3L, 5L), remaining);
  }

  @Test
  void shouldEnforceFixedCapacityAndClearCleanly() {
    final var heap = new HotTimerIndex(2);
    assertTrue(heap.add(10, 1));
    assertTrue(heap.add(20, 2));
    assertTrue(heap.isFull());
    assertFalse(heap.add(5, 3));
    assertEquals(2, heap.size());

    heap.clear();
    assertTrue(heap.isEmpty());
    assertFalse(heap.contains(1));
    assertTrue(heap.add(5, 3));
    assertEquals(3L, heap.peekTimerId());
  }
}
