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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.actor.scheduling;

import java.time.Duration;

/**
 * 调度定时任务，任务在其所属上下文中按序执行。
 *
 * <p>实现保证任务相对其绑定的上下文有序且单线程执行；不保证顺序的并发调度由继承本接口的 {@link AsyncTimerScheduler} 提供。延迟已到期的句柄再调用取消可能不生效。
 *
 * @param <L> 命令生命周期类型（在途去重的命名空间）
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface TimerScheduler<L> {

  /**
   * 在 {@code delay} 之后调度执行一个动作。
   *
   * @return 可在该动作执行前取消它的句柄
   */
  TimerHandle scheduleAfter(Duration delay, Runnable action);

  /**
   * 在 {@code delay} 之后调度执行一个任务。
   *
   * @return 可在该任务执行前取消它的句柄
   */
  TimerHandle scheduleAfter(Duration delay, TimerJob<L> job);

  /**
   * 在给定的纪元毫秒时刻调度执行一个任务。
   *
   * @return 可在该任务执行前取消它的句柄
   */
  TimerHandle scheduleAt(long epochMilli, TimerJob<L> job);

  /**
   * 在给定的纪元毫秒时刻调度执行一个动作。
   *
   * @return 可在该动作执行前取消它的句柄
   */
  TimerHandle scheduleAt(long epochMilli, Runnable action);

  /**
   * 调度周期动作，每次执行后自动重新调度，直到句柄被取消或调度器关闭。
   *
   * @return 可取消整个周期链的句柄
   */
  default TimerHandle scheduleEvery(final Duration period, final Runnable action) {
    return scheduleEvery(
        period,
        collector -> {
          action.run();
          return collector.build();
        });
  }

  /**
   * 调度周期任务，每次执行后自动重新调度，直到句柄被取消或调度器关闭。
   *
   * <p>取消会撤销当前已排队的当次执行；若取消时当次执行已在飞行中无法打断，由任务自身检查关闭标志跳过副作用。
   *
   * @return 可取消整个周期链的句柄
   */
  TimerHandle scheduleEvery(Duration period, TimerJob<L> job);

  /**
   * 创建一个单槽可重定向定时句柄：同一检查器仅持一个常驻槽位，支持高频跨线程 {@link
   * RetargetableTimerHandle#retargetEarlier(long)}（零对象分配、原位提前唤醒，无 cancel 墓碑开销）。
   *
   * @param job 到期执行的任务
   * @param minGranularityMillis 目标时刻变化小于等于该精度时忽略重复提前请求
   */
  RetargetableTimerHandle createRetargetable(TimerJob<L> job, long minGranularityMillis);

  /** 已调度工作单元的句柄，可在其执行前取消。 */
  @FunctionalInterface
  interface TimerHandle {
    void cancel();
  }

  /** 单槽可重定向定时句柄：支持无锁合并提前唤醒与 owner 线程原位重排。 */
  interface RetargetableTimerHandle extends TimerHandle {
    /** 仅当 {@code epochMilli} 比当前目标更早（超出精度）时提前唤醒；幻影逾期时强制立即补扫。 */
    void retargetEarlier(long epochMilli);

    /**
     * 设置下一次唤醒目标（与并发更早的 {@link #retargetEarlier(long)} 取 {@code min}）；传 {@link Long#MAX_VALUE}
     * 表示暂不排程。
     */
    void retarget(long epochMilli);

    /** 强制立即唤醒一次（绕过幻影等待，供 {@code rearm()} 等恢复路径调用）。 */
    void wakeNow();

    /** 非终态撤防：清除当前待排程截止时间并从队列摘除，但不永久关闭槽位（供 pause/resume 恢复路径调用）。 */
    void disarm();
  }
}
