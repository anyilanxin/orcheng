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
package com.anyilanxin.orcheng.sink.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * {@link SinkMetrics} 单元测试：覆盖拾取延迟在墙钟回拨/跨节点时钟偏差（负数差值）时的零值钳位保护。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class SinkMetricsTest {

  @Test
  void shouldClampNegativePickupLatencyToZeroOnClockSkew() {
    final var registry = new SimpleMeterRegistry();
    final var metrics = new SinkMetrics(registry, 1);

    metrics.recordPickupLatency(ValueType.TIMER, 1_000L, 893L);
    metrics.recordPickupLatency(ValueType.TIMER, 1_000L, 1_025L);

    final Timer timer =
        registry
            .find(SinkMetricsDoc.PICKUP_LATENCY.getName())
            .tag("partition", "1")
            .tag("valueType", ValueType.TIMER.name())
            .timer();
    assertThat(timer).isNotNull();
    assertThat(timer.count()).isEqualTo(2L);
    assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(25.0);
  }
}
