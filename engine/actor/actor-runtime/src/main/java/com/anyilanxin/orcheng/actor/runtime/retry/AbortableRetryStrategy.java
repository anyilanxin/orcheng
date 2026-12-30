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

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * 可中止重试：callable 返回 false 且终止条件真 → complete(false); 任何异常 → 异常完成。
 *
 * <p>返回 false 时不立即重入 actor 邮箱，而是按指数退避（10ms 起步、×2、封顶 500ms）调度 下一次尝试，避免下游持续背压时以忙旋占满属主 actor，饿死同 actor
 * 上的其他任务。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class AbortableRetryStrategy extends AbstractRetryStrategy {

  private static final Duration INITIAL_BACKOFF = Duration.ofMillis(10);
  private static final Duration MAX_BACKOFF = Duration.ofMillis(500);

  public AbortableRetryStrategy(final Actor actor) {
    this(actor.getControl());
  }

  public AbortableRetryStrategy(final ActorControl actor) {
    super(actor, INITIAL_BACKOFF, MAX_BACKOFF);
  }

  @Override
  protected void onAttemptException(
      final Exception error,
      final OperationToRetry callable,
      final BooleanSupplier terminateCondition,
      final CompletableActorFuture<Boolean> result,
      final Duration backOff) {
    result.completeExceptionally(error);
  }
}
