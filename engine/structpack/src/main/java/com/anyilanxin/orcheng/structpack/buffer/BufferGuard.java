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
package com.anyilanxin.orcheng.structpack.buffer;

/**
 * 零拷贝视图生命周期守卫（开发/测试期防误用，生产零开销）。
 *
 * <p>通过 JVM 系统属性 {@code -Dorcheng.structpack.guard=true} 开启；生产环境默认关闭， {@code static final}
 * 常量会被 JIT 死代码消除。
 *
 * <p>复用型缓冲区（如批内 Arena、事件日志段视图、RocksDB 复用缓冲）持有一个 {@link EpochTracker}， 每次复位/切下一条记录时调用 {@link
 * EpochTracker#invalidate()} 递增代数。零拷贝对象在 {@code wrap} 时记录当前代数， 若调用方未调用 {@code detach()} / {@code
 * copyTo()} 而跨轮次访问过期视图，立刻抛出 {@link IllegalStateException}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BufferGuard {

  public static final boolean ENABLED = Boolean.getBoolean("orcheng.structpack.guard");

  private BufferGuard() {}

  /** 复用缓冲区代数追踪器（单线程 actor/事务上下文内使用，无需同步）。 */
  public static final class EpochTracker {
    private long epoch = 1L;

    public long epoch() {
      return epoch;
    }

    /** 缓冲区复位或覆盖前调用：使所有仍绑定到此缓冲区的旧零拷贝视图失效。 */
    public void invalidate() {
      epoch++;
    }

    /** 校验视图代数是否仍有效；若已过期立即抛 {@link IllegalStateException}。 */
    public void verify(final long expectedEpoch) {
      if (epoch != expectedEpoch) {
        throw new IllegalStateException(
            "Stale zero-copy structpack view accessed after backing buffer was reused "
                + "(expectedEpoch="
                + expectedEpoch
                + ", currentEpoch="
                + epoch
                + "); call detach() or copyTo() to preserve state");
      }
    }
  }
}
