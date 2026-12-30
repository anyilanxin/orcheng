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

import org.agrona.collections.Long2LongHashMap;

/**
 * 有界原始类型索引最小堆：按 {@code (dueDate, timerId)} 排序，支持 O(log N) 插入与按 {@code timerId} 精准摘除。
 *
 * <p>零对象分配、预分配防扩容，专供单线程 {@code LaneActor} 使用；不支持跨线程并发访问。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class HotTimerIndex {
  static final long NO_INDEX = -1L;

  private final int capacity;
  private final long[] dueDates;
  private final long[] timerIds;
  private final Long2LongHashMap idToIndex;
  private int size;

  private long lastPoppedDueDate;
  private long lastPoppedTimerId;

  HotTimerIndex(final int capacity) {
    if (capacity <= 0) {
      throw new IllegalArgumentException("capacity must be positive, got " + capacity);
    }
    this.capacity = capacity;
    dueDates = new long[capacity];
    timerIds = new long[capacity];
    final int initialMapCapacity = (int) Math.ceil((capacity + 1) / 0.75d);
    idToIndex = new Long2LongHashMap(initialMapCapacity, 0.75f, NO_INDEX);
  }

  /** 幂等插入；已存在或已满返回 false（已存在时保持原条目不重复入堆）。 */
  boolean add(final long dueDate, final long timerId) {
    if (idToIndex.containsKey(timerId) || size >= capacity) {
      return false;
    }
    final int idx = size++;
    dueDates[idx] = dueDate;
    timerIds[idx] = timerId;
    idToIndex.put(timerId, idx);
    siftUp(idx);
    return true;
  }

  /** 按 {@code timerId} O(log N) 摘除；不存在返回 false。 */
  boolean remove(final long timerId) {
    final long rawIdx = idToIndex.remove(timerId);
    if (rawIdx == NO_INDEX) {
      return false;
    }
    final int idx = (int) rawIdx;
    final int last = --size;
    if (idx != last) {
      final long movedDue = dueDates[last];
      final long movedId = timerIds[last];
      dueDates[idx] = movedDue;
      timerIds[idx] = movedId;
      idToIndex.put(movedId, idx);
      final int movedTo = siftDown(idx);
      if (movedTo == idx) {
        siftUp(idx);
      }
    }
    return true;
  }

  /** 弹出堆顶最小条目；结果存入 {@link #lastPoppedDueDate()} 与 {@link #lastPoppedTimerId()}。 */
  boolean popMin() {
    if (size == 0) {
      return false;
    }
    lastPoppedDueDate = dueDates[0];
    lastPoppedTimerId = timerIds[0];
    idToIndex.remove(lastPoppedTimerId);
    final int last = --size;
    if (last > 0) {
      final long movedDue = dueDates[last];
      final long movedId = timerIds[last];
      dueDates[0] = movedDue;
      timerIds[0] = movedId;
      idToIndex.put(movedId, 0);
      siftDown(0);
    }
    return true;
  }

  long lastPoppedDueDate() {
    return lastPoppedDueDate;
  }

  long lastPoppedTimerId() {
    return lastPoppedTimerId;
  }

  long peekDueDate() {
    return dueDates[0];
  }

  long peekTimerId() {
    return timerIds[0];
  }

  int size() {
    return size;
  }

  int capacity() {
    return capacity;
  }

  boolean isEmpty() {
    return size == 0;
  }

  boolean isFull() {
    return size >= capacity;
  }

  boolean contains(final long timerId) {
    return idToIndex.containsKey(timerId);
  }

  void clear() {
    size = 0;
    idToIndex.clear();
  }

  private void siftUp(int idx) {
    final long d = dueDates[idx];
    final long id = timerIds[idx];
    while (idx > 0) {
      final int parent = (idx - 1) >>> 1;
      if (compare(d, id, dueDates[parent], timerIds[parent]) >= 0) {
        break;
      }
      final long pDue = dueDates[parent];
      final long pId = timerIds[parent];
      dueDates[idx] = pDue;
      timerIds[idx] = pId;
      idToIndex.put(pId, idx);
      idx = parent;
    }
    dueDates[idx] = d;
    timerIds[idx] = id;
    idToIndex.put(id, idx);
  }

  private int siftDown(int idx) {
    final long d = dueDates[idx];
    final long id = timerIds[idx];
    final int half = size >>> 1;
    while (idx < half) {
      int child = (idx << 1) + 1;
      long cDue = dueDates[child];
      long cId = timerIds[child];
      final int right = child + 1;
      if (right < size && compare(dueDates[right], timerIds[right], cDue, cId) < 0) {
        child = right;
        cDue = dueDates[right];
        cId = timerIds[right];
      }
      if (compare(d, id, cDue, cId) <= 0) {
        break;
      }
      dueDates[idx] = cDue;
      timerIds[idx] = cId;
      idToIndex.put(cId, idx);
      idx = child;
    }
    dueDates[idx] = d;
    timerIds[idx] = id;
    idToIndex.put(id, idx);
    return idx;
  }

  private static int compare(final long dueA, final long idA, final long dueB, final long idB) {
    final int cmp = Long.compare(dueA, dueB);
    return cmp != 0 ? cmp : Long.compare(idA, idB);
  }
}
