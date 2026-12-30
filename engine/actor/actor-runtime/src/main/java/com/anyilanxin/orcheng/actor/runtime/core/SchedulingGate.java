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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * 四态单原子字调度门（防丢唤醒 + 高争用零原子写）：
 *
 * <pre>
 * WAITING --(提交者 CAS 成功, 负责把 cell 入 runner 队列)--> WAKING_UP --(runner CAS 接管)--> RUNNING
 * RUNNING --(并发提交者 CAS 标记脏, 不入队)--> RUNNING_NOTIFIED
 * RUNNING_NOTIFIED --(后续并发提交者仅 volatile 读, 零原子写)--> RUNNING_NOTIFIED
 * RUNNING --(owner 排空且无待办, CAS 休眠)--> WAITING
 * RUNNING / RUNNING_NOTIFIED --(owner 让位、队列非空或 CAS 休眠失败, 直接转 WAKING_UP 并路由)--> WAKING_UP
 * </pre>
 *
 * <p>不变量：每个进入 {@code WAKING_UP} 的转换（提交者 {@code WAITING→WAKING_UP} 或 owner 收尾直转 {@code
 * WAKING_UP}）恰有一个路由责任人，因此队列中同一 cell 至多一个实例——物理移除式偷取下天然单线程执行。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class SchedulingGate {

  private static final VarHandle STATE;

  static {
    try {
      STATE = MethodHandles.lookup().findVarHandle(SchedulingGate.class, "state", int.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  public static final int WAITING = 0;
  public static final int WAKING_UP = 1;
  public static final int RUNNING = 2;
  public static final int RUNNING_NOTIFIED = 3;

  @SuppressWarnings("unused")
  private long l0, l1, l2, l3, l4, l5, l6, l7;

  @SuppressWarnings("unused")
  private volatile int state = WAITING;

  @SuppressWarnings("unused")
  private long r0, r1, r2, r3, r4, r5, r6, r7;

  /**
   * 外部唤醒信号（任意线程，入队工作之后调用）：
   *
   * <ul>
   *   <li>{@code WAITING → WAKING_UP}：CAS 胜者返回 {@code true}，负责将 cell 路由入队；
   *   <li>{@code RUNNING → RUNNING_NOTIFIED}：通知正在排空的 owner 收尾时必须重排，返回 {@code false}；
   *   <li>{@code WAKING_UP} / {@code RUNNING_NOTIFIED}：仅一次 volatile 读即返回 {@code false}（零原子写）。
   * </ul>
   *
   * @return true 表示调用者是本片段的唤醒责任人（负责入队）
   */
  public boolean signalWakeup() {
    for (; ; ) {
      final int s = state;
      if (s == WAKING_UP || s == RUNNING_NOTIFIED) {
        return false;
      }
      if (s == WAITING) {
        if (STATE.compareAndSet(this, WAITING, WAKING_UP)) {
          return true;
        }
        continue;
      }
      if (s == RUNNING) {
        if (STATE.compareAndSet(this, RUNNING, RUNNING_NOTIFIED)) {
          return false;
        }
        continue;
      }
      throw new IllegalStateException("Unexpected SchedulingGate state: " + s);
    }
  }

  /**
   * runner 从队列取走 cell 时立即调用（WAKING_UP→RUNNING 原子接管）。
   *
   * <p>必须是 CAS：取走（poll）与接管之间 submitter 可能恰好 CAS 成功再次入队，产生同一 cell 的第二份实例；CAS 失败即说明发生并发接管。
   *
   * @return false 表示门不在 WAKING_UP（平台池下不可能发生：每个进入 WAKING_UP 的片段恰一个入队者，队列中同一 cell 至多一份实例）
   */
  public boolean markRunning() {
    return STATE.compareAndSet(this, WAKING_UP, RUNNING);
  }

  /**
   * owner 排空收尾：决定休眠（{@code RUNNING→WAITING}）或直接重排（{@code RUNNING/RUNNING_NOTIFIED→WAKING_UP}）。
   *
   * <p>重排路径直接切回 {@code WAKING_UP} 而不经过 {@code WAITING}，消除旧版“先写 WAITING 再 tryWakeup”期间与并发提交者的二次 CAS
   * 竞争；全序语义保证所有在 owner {@code getAndSet(WAKING_UP)} 之前读到 {@code RUNNING_NOTIFIED} 的提交都在下一轮排空可见。
   *
   * @param mustRequeue owner 在持门期间已确认仍有待处理工作（预算/时间片让位或队列非空）
   * @return true 表示门已转为 {@code WAKING_UP}，调用方必须负责路由入队；false 表示门已安全回到 {@code WAITING}
   */
  public boolean trySleepOrRequeue(final boolean mustRequeue) {
    if (mustRequeue) {
      final int prev = (int) STATE.getAndSet(this, WAKING_UP);
      if (prev != RUNNING && prev != RUNNING_NOTIFIED) {
        throw new IllegalStateException(
            "Expected RUNNING or RUNNING_NOTIFIED on requeue, got " + prev);
      }
      return true;
    }
    if (STATE.compareAndSet(this, RUNNING, WAITING)) {
      return false;
    }
    final int prev = (int) STATE.getAndSet(this, WAKING_UP);
    if (prev != RUNNING_NOTIFIED) {
      throw new IllegalStateException(
          "Expected RUNNING_NOTIFIED after CAS(RUNNING->WAITING) failed, got " + prev);
    }
    return true;
  }

  public int state() {
    return (int) STATE.getAcquire(this);
  }
}
