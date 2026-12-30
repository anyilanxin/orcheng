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
package com.anyilanxin.orcheng.configuration.broker;

/**
 * BPMN 引擎相关配置。后续引擎可调参数统一放到这里。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class EngineCfg implements ConfigurationEntry {

  /**
   * 单次事件处理批次中 follow-up command/state 的最大数量。达到上限后当前批次会被强制提交到 raft，
   * 剩余命令留到下个批次。值越大吞吐越高但单批次内存占用和延迟也越高。
   */
  public static final int DEFAULT_MAX_BATCH = 200;

  /**
   * 定时器到期批合并窗口（毫秒）：在到期时刻基础上最多延后该时长唤醒，使相近到期的多条定时器合并为单个 Raft {@code SCHEDULED} 批次。 设为 {@code 0}
   * 表示零合并延迟（最低 p50 延迟）；设为 {@code 5} 可显著降低高并发下的 {@code SCHEDULED} append 批数（平均仅增加约 2.5ms）。
   */
  public static final long DEFAULT_TIMER_COALESCE_WINDOW_MS = 5L;

  private int maxBatch = DEFAULT_MAX_BATCH;
  private long timerCoalesceWindowMs = DEFAULT_TIMER_COALESCE_WINDOW_MS;

  public int getMaxBatch() {
    return maxBatch;
  }

  public void setMaxBatch(final int maxBatch) {
    this.maxBatch = maxBatch;
  }

  public long getTimerCoalesceWindowMs() {
    return timerCoalesceWindowMs;
  }

  public void setTimerCoalesceWindowMs(final long timerCoalesceWindowMs) {
    if (timerCoalesceWindowMs < 0L) {
      throw new IllegalArgumentException(
          "timerCoalesceWindowMs must be >= 0, got " + timerCoalesceWindowMs);
    }
    this.timerCoalesceWindowMs = timerCoalesceWindowMs;
  }

  @Override
  public String toString() {
    return "EngineCfg{maxBatch="
        + maxBatch
        + ", timerCoalesceWindowMs="
        + timerCoalesceWindowMs
        + '}';
  }
}
