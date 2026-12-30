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
import java.util.concurrent.atomic.AtomicInteger;
import org.agrona.concurrent.ManyToManyConcurrentArrayQueue;

/**
 * runner 任务队列（借鉴 Go {@code runq+global} / Tokio 混合队列）：无锁零分配 MPMC 环形数组快路径 + 无界溢出兜底。
 *
 * <p>常规负载（单 runner 待执行 cell ≤ 4096）完全落在 Agrona {@link ManyToManyConcurrentArrayQueue} 内：零节点分配、64B
 * 缓存行填充、内置 O(1) {@code size()} 彻底移除热路径 {@code LongAdder}；极端洪泛超 4096 时无缝落入 {@link
 * ConcurrentLinkedQueue} 保持严格无界与永不丢唤醒契约。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RunnerQueue {

  private static final int RING_CAPACITY = 4096;

  private final ManyToManyConcurrentArrayQueue<ActorCell> ring =
      new ManyToManyConcurrentArrayQueue<>(RING_CAPACITY);
  private final Queue<ActorCell> overflow = new ConcurrentLinkedQueue<>();
  // 仅在 ring 满（>4096 并发排队）时才写入，常规路径只做一次干净缓存行 volatile 读
  private final AtomicInteger overflowSize = new AtomicInteger();

  public void offer(final ActorCell cell) {
    if (!ring.offer(cell)) {
      // 先增计数再入队：保证 poll/isEmpty 永远不会在入队间隙误判空并提前 park
      overflowSize.incrementAndGet();
      overflow.offer(cell);
    }
  }

  public ActorCell poll() {
    final ActorCell cell = ring.poll();
    if (cell != null) {
      return cell;
    }
    if (overflowSize.get() > 0) {
      final ActorCell extra = overflow.poll();
      if (extra != null) {
        overflowSize.decrementAndGet();
        return extra;
      }
    }
    return null;
  }

  public boolean isEmpty() {
    return ring.isEmpty() && overflowSize.get() == 0;
  }

  public long size() {
    return (long) ring.size() + Math.max(0, overflowSize.get());
  }
}
