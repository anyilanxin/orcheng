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

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.Callable;

/**
 * 一次调用绑定的一次性/复用信封（fast-lane 与订阅轮询走 owner 池化复用；无返回值外部 MPSC 提交直接复用侵入式 {@code mpscNext} 链节）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ActorEnvelope implements MailboxNode {

  private static final VarHandle MPSC_NEXT;

  static {
    try {
      MPSC_NEXT =
          MethodHandles.lookup().findVarHandle(ActorEnvelope.class, "mpscNext", MailboxNode.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  public enum Kind {
    RUN,
    CALL,
    REPEAT,
    SUBSCRIPTION,
    CLOSE_REQUEST,
    LIFECYCLE
  }

  // 侵入式 Vyukov MPSC 链节指针（仅由 IntrusiveEnvelopeQueue 读写）
  @SuppressWarnings("unused")
  private volatile MailboxNode mpscNext;

  // 标记是否来自外部侵入式队列（出队后暂任新哨兵 head，仅清载荷不回 selfPool）
  boolean external;

  private Kind kind;
  private Runnable action;
  private Callable<?> callable;
  private ActorFuture<?> future;
  private SubscriptionSlot slot;

  @Override
  public MailboxNode getMpscNextAcquire() {
    return (MailboxNode) MPSC_NEXT.getAcquire(this);
  }

  @Override
  public void setMpscNextRelease(final MailboxNode next) {
    MPSC_NEXT.setRelease(this, next);
  }

  @Override
  public void setMpscNextOpaque(final MailboxNode next) {
    MPSC_NEXT.setOpaque(this, next);
  }

  @Override
  public void markExternal() {
    external = true;
  }

  @Override
  public boolean isExternal() {
    return external;
  }

  public ActorEnvelope wrap(final Kind kind, final Runnable action, final ActorFuture<?> future) {
    this.kind = kind;
    this.action = action;
    this.callable = null;
    this.future = future;
    this.slot = null;
    return this;
  }

  public ActorEnvelope wrapCall(final Callable<?> callable, final ActorFuture<?> future) {
    this.kind = Kind.CALL;
    this.action = null;
    this.callable = callable;
    this.future = future;
    this.slot = null;
    return this;
  }

  public ActorEnvelope wrapSubscription(final SubscriptionSlot slot) {
    this.kind = Kind.SUBSCRIPTION;
    this.action = null;
    this.callable = null;
    this.future = null;
    this.slot = slot;
    return this;
  }

  @Override
  public Kind getKind() {
    return kind;
  }

  @Override
  public Runnable getAction() {
    return action;
  }

  @Override
  public Callable<?> getCallable() {
    return callable;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> ActorFuture<T> getFuture() {
    return (ActorFuture<T>) future;
  }

  @Override
  public SubscriptionSlot getSlot() {
    return slot;
  }

  /** 清空业务引用（不动侵入式链表指针），防止最新哨兵节点滞留用户 lambda/future 引用。 */
  @Override
  public void clearPayload() {
    kind = null;
    action = null;
    callable = null;
    future = null;
    slot = null;
  }

  public void reset() {
    clearPayload();
    external = false;
    MPSC_NEXT.setOpaque(this, null);
  }
}
