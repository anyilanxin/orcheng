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

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 载体线程上下文：runner/虚拟载体在运行期绑定，暴露当前时钟与正在执行的 actor 控制。
 * ActorClock.current()/ActorControl.current()/CompletableActorFuture 的 actor 线程判定都经此。
 *
 * <p>默认平台载体使用 {@link CarrierThread} 直接读写字段；仅当存在虚拟载体或自定义线程工厂载体绑定时，非载体线程才回落查询 {@link
 * ThreadLocal}，彻底消除外部生产者热路径上的 {@code ThreadLocal.get()} 哈希查找。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class CarrierContext {

  private static final ThreadLocal<CarrierContext> CURRENT = new ThreadLocal<>();
  // 记录当前绑定到非 CarrierThread（虚拟线程/自定义 ThreadFactory）的活跃载体数；为 0 时外部线程零 ThreadLocal 查找
  private static final AtomicInteger CUSTOM_BOUND_COUNT = new AtomicInteger();

  private final ActorClock clock;
  private ActorControl control;

  private CarrierContext(final ActorClock clock) {
    this.clock = clock;
  }

  public static CarrierContext bind(final ActorClock clock) {
    final CarrierContext context = new CarrierContext(clock);
    final Thread current = Thread.currentThread();
    if (current instanceof final CarrierThread ct) {
      ct.carrierContext = context;
    } else {
      if (CURRENT.get() == null) {
        CUSTOM_BOUND_COUNT.incrementAndGet();
      }
      CURRENT.set(context);
    }
    return context;
  }

  public static void unbind() {
    final Thread current = Thread.currentThread();
    if (current instanceof final CarrierThread ct) {
      ct.carrierContext = null;
    } else if (CURRENT.get() != null) {
      CURRENT.remove();
      CUSTOM_BOUND_COUNT.decrementAndGet();
    }
  }

  public static CarrierContext current() {
    final Thread current = Thread.currentThread();
    if (current instanceof final CarrierThread ct) {
      return ct.carrierContext;
    }
    return CUSTOM_BOUND_COUNT.get() > 0 ? CURRENT.get() : null;
  }

  public static boolean onActorThread() {
    return current() != null;
  }

  public ActorClock getClock() {
    return clock;
  }

  /** 执行 cell 期间由 runner 设置/清除 */
  public void setCurrentControl(final ActorControl control) {
    this.control = control;
  }

  public ActorControl currentControl() {
    return control;
  }
}
