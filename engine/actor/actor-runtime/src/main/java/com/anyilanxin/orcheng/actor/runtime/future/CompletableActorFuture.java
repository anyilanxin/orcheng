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
package com.anyilanxin.orcheng.actor.runtime.future;

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.SchedulerLoggers;
import com.anyilanxin.orcheng.actor.runtime.core.ActorCell;
import com.anyilanxin.orcheng.actor.runtime.core.CarrierContext;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;

/**
 * 无锁可完成 future（借鉴 JDK {@code CompletableFuture} / Netty {@code DefaultPromise} / Scala {@code
 * DefaultPromise}）：
 *
 * <ul>
 *   <li>单字段 {@code volatile Object result}：单次全序 CAS 同时完成状态跃迁与结果发布（零二次屏障），与 {@code FutureEnvelope}
 *       融合后整对象仅 32B；
 *   <li>单监听器零包装直存 {@code volatile Object listeners}：单内联回调（{@code BiConsumer}）、单阻塞等待线程（{@code
 *       Thread}）与单 {@code ActorCell} 唤醒直接写入槽位（零 {@code ListenerNode} 分配），并发多监听器或自定义 {@code
 *       Executor} 无锁升级为 Treiber 栈。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@SuppressWarnings("NullableProblems")
public class CompletableActorFuture<V> implements ActorFuture<V> {

  private static final Logger LOG = SchedulerLoggers.FUTURE_LOGGER;
  private static final VarHandle RESULT;
  private static final VarHandle LISTENERS;

  /** 内联同步续接执行器常量：识别内联路径直接调用 {@code consumer.accept}，免去多余 lambda 与节点包装分配。 */
  public static final Executor INLINE_EXECUTOR = Runnable::run;

  // 1 参 onComplete 无 executor 警告只打一次，避免热路径日志风暴与高频 SLF4J 分发开销
  private static final AtomicBoolean WARNED_NO_EXECUTOR = new AtomicBoolean();

  // 同步 get() 阻塞前的短自旋次数：覆盖亚微秒~微秒级 actor.call().join() 完成，避免不必要的内核 park
  private static final int GET_SPIN_COUNT = 64;

  // 空值完成哨兵（区分未完成 null 与正常完成 null）
  private static final Object NIL = new Object();

  static {
    try {
      final MethodHandles.Lookup lookup = MethodHandles.lookup();
      RESULT = lookup.findVarHandle(CompletableActorFuture.class, "result", Object.class);
      LISTENERS = lookup.findVarHandle(CompletableActorFuture.class, "listeners", Object.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** 单字段状态与结果：{@code null}=未完成，{@link #NIL}=正常完成且值为 null，{@link AltResult}=异常完成，其余对象=正常完成值。 */
  @SuppressWarnings("unused")
  private volatile Object result;

  /**
   * 监听器槽位（四种互斥类型）：{@code null} 空；{@link BiConsumer} 单内联回调（零分配）；{@link Thread} 单阻塞等待者（零分配）；{@link
   * ActorCell} 单 cell 唤醒（零分配）；{@link ListenerNode} 多监听器或自定义 Executor 的 Treiber 栈头。
   */
  @SuppressWarnings("unused")
  private volatile Object listeners;

  public CompletableActorFuture() {}

  public static <V> CompletableActorFuture<V> completed() {
    return completed(null);
  }

  public static <V> CompletableActorFuture<V> completed(final V value) {
    final CompletableActorFuture<V> future = new CompletableActorFuture<>();
    future.complete(value);
    return future;
  }

  public static <V> CompletableActorFuture<V> completedExceptionally(final Throwable throwable) {
    final CompletableActorFuture<V> future = new CompletableActorFuture<>();
    future.completeExceptionally(throwable);
    return future;
  }

  /** 复用复位（回到未完成态） */
  public void setAwaitingResult() {
    LISTENERS.setOpaque(this, null);
    RESULT.setRelease(this, null);
  }

  public boolean isAwaitingResult() {
    return RESULT.getAcquire(this) == null;
  }

  @Override
  public void complete(final V value) {
    final Object encoded = value != null ? value : NIL;
    // 单次全序 CAS 同时完成状态跃迁与结果发布，并与 pushDirect/pushNode 的 CAS→getAcquire(result) 构成 Dekker 全序
    if (RESULT.compareAndSet(this, null, encoded)) {
      if (listeners != null) {
        drainListeners(encoded);
      }
    } else {
      throw new IllegalStateException("Future 已完成，不能再次完成");
    }
  }

  @Override
  public void completeExceptionally(final String failure, final Throwable throwable) {
    final Throwable cause = throwable != null ? throwable : new RuntimeException(failure);
    final AltResult alt = new AltResult(failure, cause);
    if (RESULT.compareAndSet(this, null, alt)) {
      if (listeners != null) {
        drainListeners(alt);
      }
    } else {
      throw new IllegalStateException("Future 已完成，不能再次完成");
    }
  }

  @Override
  public void completeExceptionally(final Throwable throwable) {
    completeExceptionally(throwable.getMessage(), throwable);
  }

  /** 用另一 future 的结果完成自己 */
  public void completeWith(final ActorFuture<V> otherFuture) {
    if (otherFuture.isCompletedExceptionally()) {
      completeExceptionally(otherFuture.getException());
    } else {
      try {
        complete(otherFuture.get());
      } catch (final Exception e) {
        completeExceptionally(e);
      }
    }
  }

  @Override
  public boolean cancel(final boolean mayInterruptIfRunning) {
    return false;
  }

  @Override
  public boolean isCancelled() {
    return false;
  }

  @Override
  public boolean isDone() {
    return RESULT.getAcquire(this) != null;
  }

  @Override
  public boolean isCompletedExceptionally() {
    return RESULT.getAcquire(this) instanceof AltResult;
  }

  @Override
  public Throwable getException() {
    final Object r = RESULT.getAcquire(this);
    if (r instanceof final AltResult alt) {
      return alt.cause;
    }
    throw new IllegalStateException("Future 未以异常方式完成");
  }

  public String getFailure() {
    final Object r = RESULT.getAcquire(this);
    return r instanceof final AltResult alt ? alt.failure : null;
  }

  @Override
  public V get() throws ExecutionException, InterruptedException {
    try {
      return get(Integer.MAX_VALUE, TimeUnit.MILLISECONDS);
    } catch (final TimeoutException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public V get(final long timeout, final TimeUnit unit)
      throws ExecutionException, TimeoutException, InterruptedException {
    // 已完成快路径（紧凑方法体利于 C2 极速内联）：零锁、零分配直接返回结果
    final Object r = RESULT.getAcquire(this);
    if (r != null) {
      return decodeResult(r);
    }
    return awaitResult(timeout, unit);
  }

  private V awaitResult(final long timeout, final TimeUnit unit)
      throws ExecutionException, TimeoutException, InterruptedException {
    if (CarrierContext.current() != null) {
      throwBlockingOnActorThread();
    }
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }
    // 短自旋窗口：覆盖微秒级同步 RTT（如 actor.call().join()），命中时免内核 park
    Object r;
    for (int spin = 0; spin < GET_SPIN_COUNT; spin++) {
      Thread.onSpinWait();
      r = RESULT.getAcquire(this);
      if (r != null) {
        return decodeResult(r);
      }
    }
    return awaitPark(timeout, unit);
  }

  private V awaitPark(final long timeout, final TimeUnit unit)
      throws ExecutionException, TimeoutException, InterruptedException {
    final long timeoutNanos = unit.toNanos(timeout);
    Object r;
    if (timeoutNanos <= 0L) {
      r = RESULT.getAcquire(this);
      if (r != null) {
        return decodeResult(r);
      }
      LOG.error("等待超时: {} {}", timeout, unit);
      throw new TimeoutException("等待超时: " + timeout + " " + unit);
    }
    final long deadline = System.nanoTime() + timeoutNanos;
    final Thread currentThread = Thread.currentThread();
    // 单等待者零分配直存快路径；仅当已有其他监听器时升级为 WaiterNode
    WaiterNode waiter = null;
    boolean registered;
    if (listeners == null && tryPushDirect(currentThread)) {
      registered = true;
    } else {
      waiter = new WaiterNode(currentThread);
      registered = pushNode(waiter);
    }
    if (registered) {
      try {
        while ((r = RESULT.getAcquire(this)) == null) {
          if (Thread.interrupted()) {
            throw new InterruptedException();
          }
          final long remaining = deadline - System.nanoTime();
          if (remaining <= 0L) {
            LOG.error("等待超时: {} {}", timeout, unit);
            throw new TimeoutException("等待超时: " + timeout + " " + unit);
          }
          LockSupport.parkNanos(this, remaining);
        }
      } finally {
        if (waiter != null) {
          waiter.thread = null;
        } else if (listeners == currentThread) {
          LISTENERS.compareAndSet(this, currentThread, null);
        }
      }
    } else {
      r = RESULT.getAcquire(this);
    }
    return decodeResult(r);
  }

  private static void throwBlockingOnActorThread() {
    LOG.error("Actor 在 future 未完成时调用了 get()。actor 必须非阻塞，请改用 actor.runOnCompletion()。");
    throw new IllegalStateException(
        "Actor 在 future 未完成时调用了 get()。actor 必须非阻塞，请改用 actor.runOnCompletion()。");
  }

  @SuppressWarnings("unchecked")
  private V decodeResult(final Object encoded) throws ExecutionException {
    if (encoded instanceof final AltResult alt) {
      throw new ExecutionException(alt.failure, alt.cause);
    }
    return encoded == NIL ? null : (V) encoded;
  }

  @Override
  public V join() {
    return FutureUtil.join(this);
  }

  @Override
  public V join(final long timeout, final TimeUnit timeUnit) {
    return FutureUtil.join(this, timeout, timeUnit);
  }

  @Override
  public void block(final ActorCell onCompletion) {
    if (RESULT.getAcquire(this) != null) {
      onCompletion.wakeSignal();
      return;
    }
    if (listeners == null && tryPushDirect(onCompletion)) {
      return;
    }
    if (!pushNode(new CellWakeNode(onCompletion))) {
      onCompletion.wakeSignal();
    }
  }

  @Override
  public void onComplete(final BiConsumer<V, Throwable> consumer) {
    final CarrierContext ctx = CarrierContext.current();
    final ActorControl actorControl = ctx != null ? ctx.currentControl() : null;
    if (actorControl != null) {
      actorControl.runOnCompletion(this, consumer);
    } else {
      // 测试可用; 生产代码应带 executor（仅首次警告，避免高频调用触发日志风暴）
      if (LOG.isWarnEnabled() && WARNED_NO_EXECUTOR.compareAndSet(false, true)) {
        LOG.warn(
            "[PotentiallyBlocking] ActorFuture#onComplete 回调未提供 executor。"
                + "这可能阻塞完成该 future 的 actor。请改用 onComplete(consumer, executor)。");
      }
      onComplete(consumer, INLINE_EXECUTOR);
    }
  }

  @Override
  public void onComplete(final BiConsumer<V, Throwable> consumer, final Executor executor) {
    // 已完成快路径：RESULT.getAcquire 保证结果可见，零锁零节点分配
    final Object r = RESULT.getAcquire(this);
    if (r != null) {
      dispatchEncoded(consumer, executor, r);
      return;
    }
    // 单内联回调零分配直存快路径（覆盖 99% B4/B6/andThen/ActorCell 订阅场景，免 CallbackNode 分配）
    if (executor == INLINE_EXECUTOR && listeners == null && tryPushDirect(consumer)) {
      return;
    }
    if (!pushNode(new CallbackNode<>(consumer, executor))) {
      dispatchEncoded(consumer, executor, RESULT.getAcquire(this));
    }
  }

  @Override
  public <U> ActorFuture<U> andThen(final Supplier<ActorFuture<U>> next, final Executor executor) {
    return andThen(
        (v, e) -> {
          if (e != null) {
            return CompletableActorFuture.<U>completedExceptionally(e);
          }
          return next.get();
        },
        executor);
  }

  /** 与旧语义对齐：BiFunction 形态接收上游错误（可自行恢复）；Supplier/Function 形态对上游错误 快速失败。next 返回 null 视为完成 null。 */
  @Override
  public <U> ActorFuture<U> andThen(
      final BiFunction<V, Throwable, ActorFuture<U>> next, final Executor executor) {
    final CompletableActorFuture<U> nextResult = new CompletableActorFuture<>();
    onComplete(
        (v, e) -> {
          try {
            final ActorFuture<U> nextFuture = next.apply(v, e);
            if (nextFuture == null) {
              nextResult.complete(null);
              return;
            }
            nextFuture.onComplete(
                (nv, ne) -> {
                  if (ne != null) {
                    nextResult.completeExceptionally(ne);
                  } else {
                    nextResult.complete(nv);
                  }
                },
                INLINE_EXECUTOR);
          } catch (final Throwable t) {
            nextResult.completeExceptionally(t);
          }
        },
        executor);
    return nextResult;
  }

  @Override
  public <U> ActorFuture<U> andThen(
      final Function<V, ActorFuture<U>> next, final Executor executor) {
    return andThen(
        (v, e) -> {
          if (e != null) {
            return CompletableActorFuture.completedExceptionally(e);
          }
          return next.apply(v);
        },
        executor);
  }

  @Override
  public <U> ActorFuture<U> thenApply(final Function<V, U> next, final Executor executor) {
    final CompletableActorFuture<U> nextResult = new CompletableActorFuture<>();
    onComplete(
        (v, e) -> {
          if (e != null) {
            nextResult.completeExceptionally(e);
          } else {
            try {
              nextResult.complete(next.apply(v));
            } catch (final Throwable t) {
              nextResult.completeExceptionally(t);
            }
          }
        },
        executor);
    return nextResult;
  }

  @Override
  public <U> ActorFuture<U> thenApply(final Function<V, U> next) {
    return thenApply(next, INLINE_EXECUTOR);
  }

  /** 复用关闭：已完成时清空回调并复位待复用；未完成时异常完成以唤醒阻塞等待者并清空回调 */
  public void close() {
    if (RESULT.getAcquire(this) != null) {
      LISTENERS.setVolatile(this, null);
      RESULT.setRelease(this, null);
      return;
    }
    final var cause = new CancellationException("ActorFuture 已关闭");
    final AltResult alt = new AltResult(cause.getMessage(), cause);
    if (RESULT.compareAndSet(this, null, alt)) {
      if (listeners != null) {
        drainListeners(alt);
      }
    }
  }

  // ===== 内部无锁监听器槽 / Treiber 栈 =====

  /** 尝试将单个内联监听器直接存入空槽；若 CAS 后发现已完成则协助触发 drain，保证 Dekker 零漏回调。 */
  private boolean tryPushDirect(final Object directListener) {
    if (LISTENERS.compareAndSet(this, null, directListener)) {
      final Object r = RESULT.getAcquire(this);
      if (r != null) {
        drainListeners(r);
      }
      return true;
    }
    return false;
  }

  /** 压栈监听器节点；若当前槽位是单个直存监听器则无锁包装为对应节点并升级为 Treiber 栈。 */
  private boolean pushNode(final ListenerNode node) {
    while (RESULT.getAcquire(this) == null) {
      final Object head = listeners;
      if (head == null) {
        node.next = null;
      } else if (head instanceof final ListenerNode existingNode) {
        node.next = existingNode;
      } else {
        node.next = promoteDirect(head);
      }
      if (LISTENERS.compareAndSet(this, head, node)) {
        final Object r = RESULT.getAcquire(this);
        if (r != null) {
          drainListeners(r);
        }
        return true;
      }
    }
    return false;
  }

  @SuppressWarnings("unchecked")
  private static ListenerNode promoteDirect(final Object direct) {
    if (direct instanceof final BiConsumer<?, ?> cb) {
      return new CallbackNode<>((BiConsumer<Object, Throwable>) cb, INLINE_EXECUTOR);
    }
    if (direct instanceof final Thread t) {
      return new WaiterNode(t);
    }
    if (direct instanceof final ActorCell cell) {
      return new CellWakeNode(cell);
    }
    throw new IllegalStateException("Unexpected direct listener type: " + direct.getClass());
  }

  @SuppressWarnings("unchecked")
  private void drainListeners(final Object encoded) {
    final Object raw = LISTENERS.getAndSet(this, null);
    if (raw == null) {
      return;
    }
    // 直存单等待者 / 单 cell 唤醒免去结果解包直接唤醒
    if (raw instanceof final Thread waiterThread) {
      LockSupport.unpark(waiterThread);
      return;
    }
    if (raw instanceof final ActorCell cell) {
      cell.wakeSignal();
      return;
    }
    final V res;
    final Throwable err;
    if (encoded instanceof final AltResult alt) {
      res = null;
      err = alt.cause;
    } else {
      res = encoded == NIL ? null : (V) encoded;
      err = null;
    }
    if (raw instanceof final BiConsumer<?, ?> inlineConsumer) {
      try {
        ((BiConsumer<V, Throwable>) inlineConsumer).accept(res, err);
      } catch (final RuntimeException e) {
        LOG.error("future 完成后的续接执行失败", e);
      }
      return;
    }
    final ListenerNode stack = (ListenerNode) raw;
    if (stack.next == null) {
      fireListener(stack, res, err);
      return;
    }
    ListenerNode fifo = null;
    ListenerNode cursor = stack;
    while (cursor != null) {
      final ListenerNode next = cursor.next;
      cursor.next = fifo;
      fifo = cursor;
      cursor = next;
    }
    for (ListenerNode node = fifo; node != null; ) {
      final ListenerNode next = node.next;
      node.next = null;
      fireListener(node, res, err);
      node = next;
    }
  }

  @SuppressWarnings("unchecked")
  private void fireListener(final ListenerNode node, final V res, final Throwable err) {
    if (node instanceof final WaiterNode waiter) {
      final Thread t = waiter.thread;
      if (t != null) {
        waiter.thread = null;
        LockSupport.unpark(t);
      }
    } else if (node instanceof final CellWakeNode cellNode) {
      cellNode.cell.wakeSignal();
    } else if (node instanceof final CallbackNode<?> cb) {
      dispatchCallback((BiConsumer<V, Throwable>) cb.consumer, cb.executor, res, err);
    }
  }

  @SuppressWarnings("unchecked")
  private void dispatchEncoded(
      final BiConsumer<V, Throwable> consumer, final Executor executor, final Object encoded) {
    if (encoded instanceof final AltResult alt) {
      dispatchCallback(consumer, executor, null, alt.cause);
    } else {
      dispatchCallback(consumer, executor, encoded == NIL ? null : (V) encoded, null);
    }
  }

  private void dispatchCallback(
      final BiConsumer<V, Throwable> consumer,
      final Executor executor,
      final V res,
      final Throwable err) {
    try {
      if (executor == INLINE_EXECUTOR) {
        consumer.accept(res, err);
      } else {
        executor.execute(() -> consumer.accept(res, err));
      }
    } catch (final RuntimeException e) {
      LOG.error("future 完成后的续接执行失败", e);
    }
  }

  private static final class AltResult {
    final String failure;
    final Throwable cause;

    AltResult(final String failure, final Throwable cause) {
      this.failure = failure;
      this.cause = cause;
    }
  }

  private abstract static class ListenerNode {
    ListenerNode next;
  }

  private static final class WaiterNode extends ListenerNode {
    volatile Thread thread;

    WaiterNode(final Thread thread) {
      this.thread = thread;
    }
  }

  private static final class CallbackNode<V> extends ListenerNode {
    final BiConsumer<V, Throwable> consumer;
    final Executor executor;

    CallbackNode(final BiConsumer<V, Throwable> consumer, final Executor executor) {
      this.consumer = consumer;
      this.executor = executor;
    }
  }

  private static final class CellWakeNode extends ListenerNode {
    final ActorCell cell;

    CellWakeNode(final ActorCell cell) {
      this.cell = cell;
    }
  }
}
