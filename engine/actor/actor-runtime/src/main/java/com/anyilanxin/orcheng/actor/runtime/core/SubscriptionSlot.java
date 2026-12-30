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
 * 订阅槽：条件/定时器/future 完成的可轮询载体（owner 线程轮询, 到期执行绑定的动作）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public abstract class SubscriptionSlot {

  private static final VarHandle CANCELLED;
  private static final VarHandle READY_QUEUED;

  static {
    try {
      final MethodHandles.Lookup lookup = MethodHandles.lookup();
      CANCELLED = lookup.findVarHandle(SubscriptionSlot.class, "cancelled", boolean.class);
      READY_QUEUED = lookup.findVarHandle(SubscriptionSlot.class, "readyQueued", boolean.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  protected final Runnable action;
  protected volatile boolean cancelled;

  @SuppressWarnings("unused")
  private volatile boolean readyQueued;

  // ActorCell 全量订阅侵入式双链表指针（仅 owner 线程读写，用于终态清理与 O(1) 摘除）
  SubscriptionSlot subPrev;
  SubscriptionSlot subNext;
  boolean subLinked;

  protected SubscriptionSlot(final Runnable action) {
    this.action = action;
  }

  /**
   * @return 到期则消费并返回 true
   */
  public abstract boolean pollDue();

  /**
   * @return 到期与否（不消费; 休眠前复查用）
   */
  public abstract boolean peekDue();

  public Runnable getAction() {
    return action;
  }

  public void cancel() {
    cancelled = true;
  }

  /** 原子取消：仅首次调用返回 true */
  public boolean cancelOnce() {
    return CANCELLED.compareAndSet(this, false, true);
  }

  public boolean isCancelled() {
    return cancelled;
  }

  /** 尝试将槽位标记为已入就绪队列（已取消或已入队时返回 false）。 */
  boolean tryMarkQueued() {
    return !cancelled && READY_QUEUED.compareAndSet(this, false, true);
  }

  /** 取消通知专用：忽略 cancelled 标志尝试入队，确保 owner 线程及时摘除。 */
  boolean tryMarkQueuedIgnoreCancel() {
    return READY_QUEUED.compareAndSet(this, false, true);
  }

  /**
   * 消费者从就绪队列取出槽位后立刻清除标记。须用 volatile 写（StoreLoad 屏障）：确保先于随后的 cancelled/pollDue 读取可见， 避免与并发信号或取消的 CAS
   * 互相错过而丢唤醒。
   */
  void clearQueued() {
    READY_QUEUED.setVolatile(this, false);
  }
}
