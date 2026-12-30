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
package com.anyilanxin.orcheng.actor.runtime.retry;

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * 退避重试公共基类：统一承载首拍退避、指数退避上限、终态 {@code onAbort} 中止与防挂起保护； 子类仅实现异常分类策略。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
abstract class AbstractRetryStrategy implements RetryStrategy {

  private final ActorControl actor;
  private final Duration initialBackOff;
  private final Duration maxBackOff;

  AbstractRetryStrategy(
      final ActorControl actor, final Duration initialBackOff, final Duration maxBackOff) {
    this.actor = actor;
    this.initialBackOff = initialBackOff;
    this.maxBackOff = maxBackOff;
  }

  @Override
  public ActorFuture<Boolean> runWithRetry(final OperationToRetry callable) {
    return runWithRetry(callable, () -> false);
  }

  @Override
  public ActorFuture<Boolean> runWithRetry(
      final OperationToRetry callable, final BooleanSupplier terminateCondition) {
    final CompletableActorFuture<Boolean> result = new CompletableActorFuture<>();
    attempt(callable, terminateCondition, result, initialBackOff);
    return result;
  }

  private void attempt(
      final OperationToRetry callable,
      final BooleanSupplier terminateCondition,
      final CompletableActorFuture<Boolean> result,
      final Duration backOff) {
    runGuarded(
        () -> {
          final boolean success;
          try {
            success = callable.run();
          } catch (final Exception e) {
            onAttemptException(e, callable, terminateCondition, result, backOff);
            return;
          }
          if (success) {
            result.complete(true);
          } else if (terminateCondition.getAsBoolean()) {
            result.complete(false);
          } else {
            scheduleRetry(callable, terminateCondition, result, backOff);
          }
        },
        result);
  }

  /** 子类决定异常是中止（completeExceptionally）还是继续退避重试。 */
  protected abstract void onAttemptException(
      Exception error,
      OperationToRetry callable,
      BooleanSupplier terminateCondition,
      CompletableActorFuture<Boolean> result,
      Duration backOff);

  protected final void scheduleRetry(
      final OperationToRetry callable,
      final BooleanSupplier terminateCondition,
      final CompletableActorFuture<Boolean> result,
      final Duration backOff) {
    if (actor.isClosed()) {
      completeIfPending(result, new IllegalStateException("Actor 已关闭，重试中止"));
      return;
    }
    final Duration next = nextBackOff(backOff);
    final long deadline = ActorClock.currentTimeMillis() + backOff.toMillis();
    actor
        .getCell()
        .scheduleTimer(
            deadline,
            () -> attempt(callable, terminateCondition, result, next),
            false,
            0,
            () -> completeIfPending(result, new IllegalStateException("Actor 已关闭，重试中止")));
  }

  private Duration nextBackOff(final Duration current) {
    final Duration doubled = current.multipliedBy(2);
    return doubled.compareTo(maxBackOff) > 0 ? maxBackOff : doubled;
  }

  /** 提交被拒（actor 关闭/失败）或动作内逃逸 Error 使信封异常完成时转嫁给 result, 防止调用方在 result 上 join 永久阻塞。 */
  private void runGuarded(final Runnable action, final CompletableActorFuture<Boolean> result) {
    actor
        .run(action)
        .onComplete(
            (v, e) -> {
              if (e != null && !result.isDone()) {
                result.completeExceptionally(e);
              }
            },
            CompletableActorFuture.INLINE_EXECUTOR);
  }

  private static void completeIfPending(
      final CompletableActorFuture<Boolean> result, final Throwable error) {
    if (!result.isDone()) {
      result.completeExceptionally(error);
    }
  }
}
