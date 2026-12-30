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
package com.anyilanxin.orcheng.actor.runtime.core;

import java.util.function.Consumer;

/**
 * 近轮远堆混合定时容器：近 512ms 的槽位挂 1ms × 512 桶的轮（桶内双向链表，取消摘链 O(1)、入桶 O(1)）， 更远的落远期堆（{@link
 * TimerQueue}，全局精确序）。drain 时堆顶进入近窗的槽位逐个降到轮（demote）， 轮按游标跨桶推进——跨过的桶整桶触发（桶内全部 deadline &lt; 桶终点 ≤
 * now），当前桶逐检挑出已到期者。
 *
 * <p><b>到期语义与纯最小堆严格一致</b>：deadline ≤ now 的槽位全部触发、不提前、不遗漏；时钟一次前进多毫秒时空桶 由位图跳过，大跨度推进不逐 tick
 * 空转；缓存最近截止时间 {@code cachedNextDeadline} 使主循环常规轮询退化为单次字段读。
 *
 * <p><b>触发顺序</b>：桶间按时间序、桶内按入桶序（同桶尾插 FIFO）；不同 deadline 混装（远期刚降下的同桶）时非严格 deadline 序——消费侧（置 pending +
 * 唤醒 cell）对触发顺序无语义依赖。
 *
 * <p>非线程安全：全部方法仅在 owner runner 线程调用（与被替换的纯堆同契约）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class TimerWheel {

  /** 轮的 tick（1ms）与桶数（512，2 的幂便于位掩码定位）：近窗 = 512ms */
  private static final int BUCKETS = 512;

  private static final int BUCKET_MASK = BUCKETS - 1;
  private static final long NEAR_SPAN = BUCKETS;
  private static final int WORD_SHIFT = 6;
  private static final int WORD_MASK = Long.SIZE - 1;
  private static final int BITMAP_WORDS = BUCKETS >>> WORD_SHIFT;

  private final TimerSlot[] heads = new TimerSlot[BUCKETS];
  private final TimerSlot[] tails = new TimerSlot[BUCKETS];

  /** 非空桶位图（桶空即清位）：跨桶推进与近窗探测跳空用 */
  private final long[] nonEmpty = new long[BITMAP_WORDS];

  /** 远期堆：deadline 超出近窗的槽位在此保持全局精确序（量小、变动少） */
  private final TimerQueue deferred = new TimerQueue();

  /** 已推进到的时间（ms，单调不减） */
  private long currentTime;

  /** 轮游标 tick：此前的桶都已处理（触发或空），此 tick 的桶待跨 */
  private long cursorTick;

  private int size;

  /** 缓存的最近截止时间：仅在摘除最早桶或 drainExpired 后置脏，常规主循环 nextDeadline() O(1) 单字段读 */
  private long cachedNextDeadline = Long.MAX_VALUE;

  private boolean nextDeadlineDirty;

  boolean isEmpty() {
    return size == 0;
  }

  int size() {
    return size;
  }

  /** 已推进到的时间（ms；仅测试观测用） */
  long currentTime() {
    return currentTime;
  }

  /**
   * 入容器：近窗落轮桶（O(1)），远期落远期堆（O(log n)）。近窗以<b>游标</b>为参照（桶号模 512 复用，只有相对游标前方 &lt; 512 tick
   * 的桶无圈数歧义）；已过期（≤ currentTime）的挂当前桶，由部分触发逐检放行、不落游标身后的死桶。
   */
  void offer(final TimerSlot slot) {
    final long deadline = slot.getDeadlineMillis();
    if (deadline < cursorTick + NEAR_SPAN) {
      link(deadline <= currentTime ? currentBucket() : bucketOf(deadline), slot);
    } else {
      slot.wheelLevel = 1;
      deferred.offer(slot);
    }
    size++;
    if (!nextDeadlineDirty && deadline < cachedNextDeadline) {
      cachedNextDeadline = deadline;
    }
  }

  /** 摘除（取消路径）；未挂则什么都不做（幂等） */
  void remove(final TimerSlot slot) {
    if (slot.wheelLevel == 0) {
      unlink(slot);
      size--;
    } else if (slot.wheelLevel == 1) {
      slot.wheelLevel = -1;
      deferred.remove(slot);
      size--;
    } else {
      return;
    }
    if (size == 0) {
      cachedNextDeadline = Long.MAX_VALUE;
      nextDeadlineDirty = false;
    } else if (!nextDeadlineDirty && slot.getDeadlineMillis() <= cachedNextDeadline) {
      nextDeadlineDirty = true;
    }
  }

  /**
   * 推进到 now 并触发全部 deadline ≤ now 的槽位。已取消的槽位顺链丢弃（不进 visitor）。 visitor 内再 offer（recurring 重排）安全：重排
   * deadline ≥ now + 1ms，落在未来桶或远期堆，不打断本轮推进。
   */
  void drainExpired(final long now, final Consumer<TimerSlot> visitor) {
    if (now > currentTime) {
      currentTime = now;
    }

    // 1) 轮推进：游标到当前 tick 之间的桶全部跨过（桶内 deadline < 桶终点 ≤ currentTime，整桶触发）；
    //    必须先于降轮执行——之后的挂桶以追平的游标为参照，桶圈数无歧义
    final long nowTick = currentTime;
    while (cursorTick <= nowTick) {
      final int cursorBucket = (int) (cursorTick & BUCKET_MASK);
      final int bucket = nextNonEmptyBucket(cursorBucket);
      if (bucket < 0) {
        cursorTick = nowTick;
        break;
      }
      final long bucketTick = cursorTick + ((bucket - cursorBucket) & BUCKET_MASK);
      if (bucketTick >= nowTick) {
        break;
      }
      expireWholeBucket(bucket, visitor);
      cursorTick = bucketTick + 1;
    }
    if (cursorTick < nowTick) {
      cursorTick = nowTick;
    }

    // 2) 远期堆：堆顶已到期的直接触发；进入近窗的降到轮（此刻游标已追平 currentTime，降轮挂桶无圈数歧义）
    while (!deferred.isEmpty()) {
      final TimerSlot top = deferred.peek();
      if (top.getDeadlineMillis() <= currentTime) {
        deferred.poll();
        top.wheelLevel = -1;
        size--;
        if (!top.isCancelled()) {
          visitor.accept(top);
        }
        continue;
      }
      if (top.getDeadlineMillis() < cursorTick + NEAR_SPAN) {
        deferred.poll();
        top.wheelLevel = -1;
        if (top.isCancelled()) {
          size--;
          continue;
        }
        link(bucketOf(top.getDeadlineMillis()), top);
        continue;
      }
      break;
    }

    // 3) 当前 tick 桶：桶内 deadline ∈ [t, t+1)，只挑 ≤ currentTime 的（精确到期，不提前）
    expirePartialBucket((int) (nowTick & BUCKET_MASK), visitor);

    if (size == 0) {
      cachedNextDeadline = Long.MAX_VALUE;
      nextDeadlineDirty = false;
    } else {
      nextDeadlineDirty = true;
    }
  }

  /** 最近的 deadline（精确值；空容器 Long.MAX_VALUE）。供载体计算 park 时长与主循环快检。 */
  long nextDeadline() {
    if (size == 0) {
      return Long.MAX_VALUE;
    }
    if (!nextDeadlineDirty) {
      return cachedNextDeadline;
    }
    cachedNextDeadline = computeNextDeadline();
    nextDeadlineDirty = false;
    return cachedNextDeadline;
  }

  private long computeNextDeadline() {
    long min = deferred.isEmpty() ? Long.MAX_VALUE : deferred.peek().getDeadlineMillis();
    final int from = (int) (currentTime & BUCKET_MASK);
    final int bucket = nextNonEmptyBucket(from);
    if (bucket >= 0) {
      if (bucket != from) {
        final long bucketDeadline = heads[bucket].getDeadlineMillis();
        if (bucketDeadline < min) {
          min = bucketDeadline;
        }
      } else {
        for (TimerSlot slot = heads[bucket]; slot != null; slot = slot.next) {
          final long d = slot.getDeadlineMillis();
          if (d < min) {
            min = d;
            if (min <= currentTime) {
              break;
            }
          }
        }
      }
    }
    return min;
  }

  /* ---------- 内部：轮桶链表 ---------- */

  private void link(final int bucket, final TimerSlot slot) {
    slot.wheelLevel = 0;
    slot.wheelBucket = bucket;
    slot.prev = tails[bucket];
    slot.next = null;
    if (tails[bucket] != null) {
      tails[bucket].next = slot;
    } else {
      heads[bucket] = slot;
      nonEmpty[bucket >>> WORD_SHIFT] |= 1L << (bucket & WORD_MASK);
    }
    tails[bucket] = slot;
  }

  private void unlink(final TimerSlot slot) {
    final int bucket = slot.wheelBucket;
    if (slot.prev != null) {
      slot.prev.next = slot.next;
    } else if (heads[bucket] == slot) {
      heads[bucket] = slot.next;
    }
    if (slot.next != null) {
      slot.next.prev = slot.prev;
    } else if (tails[bucket] == slot) {
      tails[bucket] = slot.prev;
      if (tails[bucket] == null) {
        nonEmpty[bucket >>> WORD_SHIFT] &= ~(1L << (bucket & WORD_MASK));
      }
    }
    slot.wheelLevel = -1;
    slot.wheelBucket = -1;
    slot.prev = null;
    slot.next = null;
  }

  /** 整桶触发并清位图（调用前提：桶覆盖区间已被 currentTime 跨过） */
  private void expireWholeBucket(final int bucket, final Consumer<TimerSlot> visitor) {
    TimerSlot slot = heads[bucket];
    heads[bucket] = null;
    tails[bucket] = null;
    nonEmpty[bucket >>> WORD_SHIFT] &= ~(1L << (bucket & WORD_MASK));
    while (slot != null) {
      final TimerSlot next = slot.next;
      slot.wheelLevel = -1;
      slot.wheelBucket = -1;
      slot.prev = null;
      slot.next = null;
      size--;
      if (!slot.isCancelled()) {
        visitor.accept(slot);
      }
      slot = next;
    }
  }

  /** 部分触发：桶内可能混装未到期者（当前桶 + 刚从堆降下的），按 deadline 逐检，未到期者按原序链回 */
  private void expirePartialBucket(final int bucket, final Consumer<TimerSlot> visitor) {
    if (heads[bucket] == null) {
      return;
    }
    final TimerSlot head = heads[bucket];
    heads[bucket] = null;
    tails[bucket] = null;
    nonEmpty[bucket >>> WORD_SHIFT] &= ~(1L << (bucket & WORD_MASK));
    TimerSlot slot = head;
    while (slot != null) {
      final TimerSlot next = slot.next;
      final boolean expired = slot.isCancelled() || slot.getDeadlineMillis() <= currentTime;
      slot.wheelLevel = -1;
      slot.wheelBucket = -1;
      slot.prev = null;
      slot.next = null;
      if (expired) {
        size--;
        if (!slot.isCancelled()) {
          visitor.accept(slot);
        }
      } else {
        link(bucket, slot);
      }
      slot = next;
    }
  }

  /* ---------- 内部：定位 ---------- */

  private static int bucketOf(final long millis) {
    return (int) (millis & BUCKET_MASK);
  }

  private int currentBucket() {
    return (int) (currentTime & BUCKET_MASK);
  }

  /** 自 from（含）起顺时针找最近非空桶（位图 trailingZeros 单指令跳过空位）；无返回 -1 */
  private int nextNonEmptyBucket(final int from) {
    int bucket = from & BUCKET_MASK;
    int scanned = 0;
    while (scanned < BUCKETS) {
      final int wordIndex = bucket >>> WORD_SHIFT;
      final int bit = bucket & WORD_MASK;
      final long masked = nonEmpty[wordIndex] >>> bit;
      if (masked != 0L) {
        final int offset = Long.numberOfTrailingZeros(masked);
        if (scanned + offset < BUCKETS) {
          return bucket + offset;
        }
        return -1;
      }
      final int step = Long.SIZE - bit;
      scanned += step;
      bucket = (bucket + step) & BUCKET_MASK;
    }
    return -1;
  }
}
