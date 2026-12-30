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
package com.anyilanxin.orcheng.protocol.admin.impl.eventlog;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 协议层 EventLog 写入计数指标（ENG-P2-47，与 Grafana 面板对齐）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class ProtocolEventLogMetrics {
  private final MeterRegistry registry;
  private final ConcurrentHashMap<String, Counter> typedCounters = new ConcurrentHashMap<>();

  ProtocolEventLogMetrics(final MeterRegistry registry) {
    this.registry = registry;
  }

  void recordAppended(final String valueType) {
    if (registry == null) {
      return;
    }
    typedCounters
        .computeIfAbsent(
            valueType,
            key ->
                Counter.builder("protocol.eventlog.append.count")
                    .tag("valueType", valueType)
                    .register(registry))
        .increment();
  }
}
