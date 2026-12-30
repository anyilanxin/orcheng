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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.eventlog.impl.flow;

/**
 * 在途批 FIFO 环形队列：按单调序列 {@code head}/{@code tail} 索引原始数组（初始 2 的幂容量，满容倍增扩容）。
 *
 * <p>为什么不用 {@code lastPosition & MASK} 哈希槽：{@code USER_COMMAND} 与 {@code PROCESSING_RESULT}/ {@code
 * SCHEDULED}/{@code INTER_PARTITION} 共享递增 position；仅登记用户批却按 position 取模寻址时， 中间穿插的非用户事件可轻易跨越 1024
 * 槽距，导致 {@code nextActive} 漏扫或槽冲突跳游标，永久泄漏窗口与字节预留。 改为单调 FIFO 环后（依赖 {@code
 * PositionSequencer.appendUnderLock} 严格按 {@code lastPosition} 升序入队）：
 *
 * <ul>
 *   <li>{@link #add}：恒 O(1)，零碰撞、零误驱逐；
 *   <li>{@link #popUpTo} / {@link #oldestPosition}：均摊 O(1) 从 {@code head} 推进；
 *   <li>{@link #releaseExact}：在 {@code [head, tail)} 上二分查找打墓碑，O(log N)。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class InflightRing {

  private static final int DEFAULT_INITIAL_CAPACITY = 1024;

  private long[] positions;
  private long[] appendedAtNanos;
  private int[] frameBytes;
  private int[] entryCounts;
  private boolean[] active;
  private int mask;
  private long head;
  private long tail;

  /** 上一次 pop/release 命中的批字段（调用方在持锁下紧随读取，零对象分配） */
  private long lastPoppedAppendedAtNanos;

  private int lastPoppedFrameBytes;
  private int lastPoppedEntryCount;

  InflightRing() {
    this(DEFAULT_INITIAL_CAPACITY);
  }

  InflightRing(final int minCapacity) {
    final int capacity = nextPowerOfTwo(Math.max(DEFAULT_INITIAL_CAPACITY, minCapacity));
    this.positions = new long[capacity];
    this.appendedAtNanos = new long[capacity];
    this.frameBytes = new int[capacity];
    this.entryCounts = new int[capacity];
    this.active = new boolean[capacity];
    this.mask = capacity - 1;
  }

  /** 按 {@code lastPosition} 严格升序登记在途批；满容自动倍增扩容（零碰撞、零驱逐）。 */
  void add(final long lastPosition, final long nanos, final int bytes, final int entryCount) {
    if (tail - head == positions.length) {
      grow();
    }
    final int slot = (int) (tail & mask);
    positions[slot] = lastPosition;
    appendedAtNanos[slot] = nanos;
    frameBytes[slot] = bytes;
    entryCounts[slot] = Math.max(1, entryCount);
    active[slot] = true;
    tail++;
  }

  /** 最老活跃批的 {@code lastPosition}；为空返回 {@link Long#MAX_VALUE}。 */
  long oldestPosition() {
    skipInactiveHead();
    return head == tail ? Long.MAX_VALUE : positions[(int) (head & mask)];
  }

  boolean isEmpty() {
    return oldestPosition() == Long.MAX_VALUE;
  }

  /**
   * 弹出队首 {@code lastPosition <= maxPositionInclusive} 的首个活跃批。
   *
   * @return true 表示成功弹出（随即经 {@link #lastPoppedAppendedAtNanos()} / {@link #lastPoppedFrameBytes()}
   *     读取字段）
   */
  boolean popUpTo(final long maxPositionInclusive) {
    skipInactiveHead();
    if (head == tail) {
      return false;
    }
    final int slot = (int) (head & mask);
    if (positions[slot] > maxPositionInclusive) {
      return false;
    }
    lastPoppedAppendedAtNanos = appendedAtNanos[slot];
    lastPoppedFrameBytes = frameBytes[slot];
    lastPoppedEntryCount = entryCounts[slot];
    active[slot] = false;
    head++;
    skipInactiveHead();
    return true;
  }

  /**
   * 精确释放单个在途批（二分定位打墓碑，不误伤更早或更晚的活跃批）。
   *
   * @return true 表示找到且由活跃转为释放（可经 {@link #lastPoppedFrameBytes()} / {@link #lastPoppedEntryCount()}
   *     读取字段）
   */
  boolean releaseExact(final long lastPosition) {
    final long seq = findSequence(lastPosition);
    if (seq < 0) {
      return false;
    }
    final int slot = (int) (seq & mask);
    if (!active[slot]) {
      return false;
    }
    lastPoppedAppendedAtNanos = appendedAtNanos[slot];
    lastPoppedFrameBytes = frameBytes[slot];
    lastPoppedEntryCount = entryCounts[slot];
    active[slot] = false;
    skipInactiveHead();
    return true;
  }

  long lastPoppedAppendedAtNanos() {
    return lastPoppedAppendedAtNanos;
  }

  int lastPoppedFrameBytes() {
    return lastPoppedFrameBytes;
  }

  int lastPoppedEntryCount() {
    return lastPoppedEntryCount;
  }

  boolean isActive(final long lastPosition) {
    final long seq = findSequence(lastPosition);
    return seq >= 0 && active[(int) (seq & mask)];
  }

  int size() {
    return (int) (tail - head);
  }

  private void skipInactiveHead() {
    while (head < tail && !active[(int) (head & mask)]) {
      head++;
    }
    if (head == tail) {
      head = 0;
      tail = 0;
    }
  }

  private long findSequence(final long target) {
    long lo = head;
    long hi = tail - 1;
    while (lo <= hi) {
      final long mid = (lo + hi) >>> 1;
      final long val = positions[(int) (mid & mask)];
      if (val < target) {
        lo = mid + 1;
      } else if (val > target) {
        hi = mid - 1;
      } else {
        return mid;
      }
    }
    return -1L;
  }

  private void grow() {
    final int oldCap = positions.length;
    final int newCap = oldCap << 1;
    if (newCap <= 0) {
      throw new IllegalStateException("InflightRing capacity overflow");
    }
    final long[] newPositions = new long[newCap];
    final long[] newNanos = new long[newCap];
    final int[] newBytes = new int[newCap];
    final int[] newCounts = new int[newCap];
    final boolean[] newActive = new boolean[newCap];
    int write = 0;
    for (long seq = head; seq < tail; seq++) {
      final int oldSlot = (int) (seq & mask);
      if (!active[oldSlot]) {
        continue;
      }
      newPositions[write] = positions[oldSlot];
      newNanos[write] = appendedAtNanos[oldSlot];
      newBytes[write] = frameBytes[oldSlot];
      newCounts[write] = entryCounts[oldSlot];
      newActive[write] = true;
      write++;
    }
    positions = newPositions;
    appendedAtNanos = newNanos;
    frameBytes = newBytes;
    entryCounts = newCounts;
    active = newActive;
    mask = newCap - 1;
    head = 0;
    tail = write;
  }

  private static int nextPowerOfTwo(final int value) {
    if (value >= (1 << 30)) {
      return 1 << 30;
    }
    final int highest = Integer.highestOneBit(value - 1);
    return highest == 0 ? 1 : highest << 1;
  }
}
