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
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.Callable;

/**
 * 单对象融合信封与 {@link CompletableActorFuture}（借鉴 Netty {@code PromiseTask} / JDK {@code
 * ForkJoinTask}）：合并单字段 {@code task} 后整对象仅 32B（压缩指针，半条缓存行），一次外部 {@code submit()}/{@code call()} 仅 1
 * 次堆分配。
 *
 * @param <V> 结果类型
 * @author zxuanhong
 * @since 2026.12.0
 */
final class FutureEnvelope<V> extends CompletableActorFuture<V> implements MailboxNode {

  private static final VarHandle MPSC_NEXT;

  static {
    try {
      MPSC_NEXT =
          MethodHandles.lookup().findVarHandle(FutureEnvelope.class, "mpscNext", MailboxNode.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  @SuppressWarnings("unused")
  private volatile MailboxNode mpscNext;

  private ActorEnvelope.Kind kind;
  // RUN/LIFECYCLE 存 Runnable，CALL 存 Callable<V>，合并为单字段将整对象由 48B 压缩至 32B
  private Object task;

  FutureEnvelope(final ActorEnvelope.Kind kind, final Runnable action, final Callable<V> callable) {
    if (callable != null) {
      this.kind = ActorEnvelope.Kind.CALL;
      this.task = callable;
    } else {
      this.kind = kind;
      this.task = action;
    }
  }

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
    // FutureEnvelope 仅用于外部提交，天然为 external
  }

  @Override
  public boolean isExternal() {
    return true;
  }

  @Override
  public ActorEnvelope.Kind getKind() {
    return kind;
  }

  @Override
  public Runnable getAction() {
    return kind != ActorEnvelope.Kind.CALL ? (Runnable) task : null;
  }

  @Override
  public Callable<?> getCallable() {
    return kind == ActorEnvelope.Kind.CALL ? (Callable<?>) task : null;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> ActorFuture<T> getFuture() {
    return (ActorFuture<T>) this;
  }

  @Override
  public SubscriptionSlot getSlot() {
    return null;
  }

  /** 仅清空任务载荷引用，不动 {@code mpscNext} 与 {@link CompletableActorFuture} 的结果字段。 */
  @Override
  public void clearPayload() {
    kind = null;
    task = null;
  }
}
