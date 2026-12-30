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
package com.anyilanxin.orcheng.engine.dmn;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * DMN 决策评估指标（仅保留低基数 result 标签，避免 decisionKey 引发序列爆炸，ENG-P2-34）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class DmnMetrics {
  private final MeterRegistry meterRegistry;

  DmnMetrics(final MeterRegistry meterRegistry) {
    this.meterRegistry = meterRegistry;
  }

  Timer.Sample startTimer() {
    return Timer.start(meterRegistry);
  }

  void record(final Timer.Sample sample, final String outcome) {
    Counter.builder("dmn.decision.evaluations")
        .tag("result", outcome)
        .register(meterRegistry)
        .increment();
    sample.stop(
        Timer.builder("dmn.decision.evaluation.duration")
            .tag("result", outcome)
            .register(meterRegistry));
  }
}
