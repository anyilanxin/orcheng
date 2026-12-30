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
import com.anyilanxin.orcheng.actor.runtime.SchedulerLoggers;
import com.anyilanxin.orcheng.actor.runtime.exception.RecoverableException;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;

/**
 * 仅 RecoverableException 重试; 其他异常 → 异常完成。
 *
 * <p>失败不立即重入邮箱, 而是按指数退避（10ms 起步、×2、封顶 500ms）调度下一次尝试, 避免下游持续 背压时以忙旋占满属主 actor, 饿死同 actor 上的其他任务。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RecoverableRetryStrategy extends AbstractRetryStrategy {

  private static final Logger LOG = SchedulerLoggers.ACTOR_LOGGER;
  private static final Duration INITIAL_BACKOFF = Duration.ofMillis(10);
  private static final Duration MAX_BACKOFF = Duration.ofMillis(500);

  public RecoverableRetryStrategy(final Actor actor) {
    this(actor.getControl());
  }

  public RecoverableRetryStrategy(final ActorControl actor) {
    super(actor, INITIAL_BACKOFF, MAX_BACKOFF);
  }

  @Override
  protected void onAttemptException(
      final Exception error,
      final OperationToRetry callable,
      final BooleanSupplier terminateCondition,
      final CompletableActorFuture<Boolean> result,
      final Duration backOff) {
    if (error instanceof RecoverableException) {
      LOG.warn("发生可恢复异常，退避 {} 后重试", backOff, error);
      if (terminateCondition.getAsBoolean()) {
        result.complete(false);
        return;
      }
      scheduleRetry(callable, terminateCondition, result, backOff);
      return;
    }
    result.completeExceptionally(error);
  }
}
