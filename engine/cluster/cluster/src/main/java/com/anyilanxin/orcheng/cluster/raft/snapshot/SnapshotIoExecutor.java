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
package com.anyilanxin.orcheng.cluster.raft.snapshot;

import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 快照传输服务端共享有界 I/O 线程池（替代 {@code ForkJoinPool.commonPool()}，防止 4 MiB 阻塞磁盘读写饿死 JVM 全局公共池）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class SnapshotIoExecutor {

  private static final int QUEUE_CAPACITY = 1024;
  private static final ThreadPoolExecutor EXECUTOR = createExecutor();

  private SnapshotIoExecutor() {}

  public static Executor executor() {
    return EXECUTOR;
  }

  private static ThreadPoolExecutor createExecutor() {
    final int cpus = Runtime.getRuntime().availableProcessors();
    final int core = Math.min(4, Math.max(2, cpus));
    final int max = Math.max(4, cpus);
    final AtomicInteger counter = new AtomicInteger();
    return new ThreadPoolExecutor(
        core,
        max,
        60L,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(QUEUE_CAPACITY),
        runnable -> {
          final Thread thread =
              new Thread(runnable, "raft-snapshot-io-" + counter.incrementAndGet());
          thread.setDaemon(true);
          return thread;
        },
        new ThreadPoolExecutor.AbortPolicy());
  }
}
