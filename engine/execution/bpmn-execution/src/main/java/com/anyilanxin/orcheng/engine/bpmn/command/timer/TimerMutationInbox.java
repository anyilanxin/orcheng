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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 定时器变更无锁 SPSC 环形队列：主引擎线程单写（{@code CREATE}/{@code CANCEL}），调度车道单读批量排空。
 *
 * <p>零对象分配；环满时 {@code CREATE} 自动将 {@code dueDate} 压入 {@link #overflowColdFloor} 交由 RocksDB
 * 冷层补齐（永不阻塞、永不丢定时器），{@code CANCEL} 可安全忽略（执行端按主表存在性幂等兜底）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class TimerMutationInbox {
  /** {@code opAndDueDate} 哨兵：表示取消事件；其余值均为创建事件的 {@code dueDate}。 */
  static final long CANCEL_OP = Long.MIN_VALUE;

  private static final VarHandle HEAD;
  private static final VarHandle TAIL;

  static {
    try {
      final var lookup = MethodHandles.lookup();
      HEAD = lookup.findVarHandle(TimerMutationInbox.class, "head", long.class);
      TAIL = lookup.findVarHandle(TimerMutationInbox.class, "tail", long.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final int mask;
  private final long[] timerIds;
  private final long[] opDueDates;
  private final AtomicLong overflowColdFloor = new AtomicLong(Long.MAX_VALUE);

  @SuppressWarnings("unused")
  private volatile long head;

  @SuppressWarnings("unused")
  private volatile long tail;

  TimerMutationInbox(final int capacityPowerOfTwo) {
    if (capacityPowerOfTwo <= 0 || (capacityPowerOfTwo & (capacityPowerOfTwo - 1)) != 0) {
      throw new IllegalArgumentException(
          "capacity must be a positive power of two, got " + capacityPowerOfTwo);
    }
    mask = capacityPowerOfTwo - 1;
    timerIds = new long[capacityPowerOfTwo];
    opDueDates = new long[capacityPowerOfTwo];
  }

  /** 生产者（主引擎线程）：入环一条创建事件；环满或哨兵冲突时回退冷层水位。 */
  boolean offerCreate(final long timerId, final long dueDate) {
    if (dueDate == CANCEL_OP || dueDate < 0L) {
      recordColdFloor(dueDate);
      return false;
    }
    final long currentTail = (long) TAIL.getOpaque(this);
    final long currentHead = (long) HEAD.getAcquire(this);
    if (currentTail - currentHead > mask) {
      recordColdFloor(dueDate);
      return false;
    }
    final int idx = (int) (currentTail & mask);
    timerIds[idx] = timerId;
    opDueDates[idx] = dueDate;
    TAIL.setRelease(this, currentTail + 1);
    return true;
  }

  /** 生产者（主引擎线程）：入环一条取消事件；环满时安全丢弃（主引擎执行前会校验主表存在性）。 */
  boolean offerCancel(final long timerId) {
    final long currentTail = (long) TAIL.getOpaque(this);
    final long currentHead = (long) HEAD.getAcquire(this);
    if (currentTail - currentHead > mask) {
      return false;
    }
    final int idx = (int) (currentTail & mask);
    timerIds[idx] = timerId;
    opDueDates[idx] = CANCEL_OP;
    TAIL.setRelease(this, currentTail + 1);
    return true;
  }

  /** 任意线程：压低冷层补扫水位（用于环满、append 回滚、主引擎异常回滚、强制全量重扫）。 */
  void recordColdFloor(final long dueDate) {
    overflowColdFloor.accumulateAndGet(dueDate, Math::min);
  }

  /** 消费者（车道线程）：排空当前可见变更并取出累积的冷层回退水位（无回退返回 {@link Long#MAX_VALUE}）。 */
  long drain(final MutationConsumer consumer) {
    long currentHead = (long) HEAD.getOpaque(this);
    final long currentTail = (long) TAIL.getAcquire(this);
    while (currentHead < currentTail) {
      final int idx = (int) (currentHead & mask);
      final long id = timerIds[idx];
      final long opDue = opDueDates[idx];
      if (opDue == CANCEL_OP) {
        consumer.onCancel(id);
      } else {
        consumer.onCreate(id, opDue);
      }
      currentHead++;
    }
    if (currentHead != (long) HEAD.getOpaque(this)) {
      HEAD.setRelease(this, currentHead);
    }
    return overflowColdFloor.getAndSet(Long.MAX_VALUE);
  }

  /** 丢弃全部待处理变更与冷层回退水位（供恢复/重建路径清空旧内存视图后调用）。 */
  void clear() {
    final long currentTail = (long) TAIL.getAcquire(this);
    HEAD.setRelease(this, currentTail);
    overflowColdFloor.set(Long.MAX_VALUE);
  }

  interface MutationConsumer {
    void onCreate(long timerId, long dueDate);

    void onCancel(long timerId);
  }
}
