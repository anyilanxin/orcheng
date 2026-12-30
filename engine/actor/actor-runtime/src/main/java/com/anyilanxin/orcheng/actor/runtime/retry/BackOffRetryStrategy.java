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
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;

/**
 * 指数退避重试：1s 起步 ×2 封顶 maxBackOff; 异常也退避重试。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BackOffRetryStrategy extends AbstractRetryStrategy {

  private static final Logger LOG = SchedulerLoggers.ACTOR_LOGGER;
  private static final Duration INITIAL_BACKOFF = Duration.ofSeconds(1);

  public BackOffRetryStrategy(final Actor actor, final Duration maxBackOff) {
    this(actor.getControl(), maxBackOff);
  }

  public BackOffRetryStrategy(final ActorControl actor, final Duration maxBackOff) {
    super(actor, INITIAL_BACKOFF, maxBackOff);
  }

  @Override
  protected void onAttemptException(
      final Exception error,
      final OperationToRetry callable,
      final BooleanSupplier terminateCondition,
      final CompletableActorFuture<Boolean> result,
      final Duration backOff) {
    LOG.warn("重试操作失败，退避 {} 后重试", backOff, error);
    if (terminateCondition.getAsBoolean()) {
      result.complete(false);
      return;
    }
    scheduleRetry(callable, terminateCondition, result, backOff);
  }
}
