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

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.LongAdder;

/**
 * runner 任务队列：MC 添加（任意提交线程）+ MC 消费（owner 优先 + 空闲 thief 偷取）。 物理移除；gate 保证同一 cell 至多一个排队实例, 无需 claim
 * 竞争。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RunnerQueue {

  private final Queue<ActorCell> queue = new ConcurrentLinkedQueue<>();
  private final LongAdder size = new LongAdder();

  /** 无条件入队（热路径不再调用 LongAdder.sum()，size 仅用于低频 Gauge 观测与冷路径初次 P2C 选槽） */
  public void offer(final ActorCell cell) {
    size.increment();
    queue.offer(cell);
  }

  public ActorCell poll() {
    final ActorCell cell = queue.poll();
    if (cell != null) {
      size.decrement();
    }
    return cell;
  }

  public boolean isEmpty() {
    return queue.isEmpty();
  }

  public long size() {
    return Math.max(0L, size.sum());
  }
}
