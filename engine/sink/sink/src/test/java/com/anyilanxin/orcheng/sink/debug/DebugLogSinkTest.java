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
package com.anyilanxin.orcheng.sink.debug;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.sink.api.context.CancellableTask;
import com.anyilanxin.orcheng.sink.api.context.RecordMatcher;
import com.anyilanxin.orcheng.sink.api.context.SinkConfiguration;
import com.anyilanxin.orcheng.sink.api.context.SinkContext;
import com.anyilanxin.orcheng.sink.api.context.SinkController;
import com.anyilanxin.orcheng.sink.query.SinkQueryService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.InstantSource;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class DebugLogSinkTest {

  @Test
  void shouldAcknowledgePositionOnEachRecord() {
    final var sink = new DebugLogSink();
    final var ackedPosition = new AtomicLong(-1L);

    sink.initialize(stubContext());
    sink.start(
        new SinkController() {
          @Override
          public void updatePosition(final long position) {
            ackedPosition.set(position);
          }

          @Override
          public void updatePosition(final long position, final byte[] metadata) {
            ackedPosition.set(position);
          }

          @Override
          public long getPosition() {
            return ackedPosition.get();
          }

          @Override
          public CancellableTask scheduleTask(final Duration delay, final Runnable task) {
            return () -> {};
          }

          @Override
          public Optional<byte[]> readMetadata() {
            return Optional.empty();
          }
        });

    sink.sink(stubRecord(42L));
    assertThat(ackedPosition.get()).isEqualTo(42L);

    sink.sink(stubRecord(99L));
    assertThat(ackedPosition.get()).isEqualTo(99L);

    sink.close();
  }

  private static SinkContext stubContext() {
    final var meters = new SimpleMeterRegistry();
    final var config =
        new SinkConfiguration() {
          @Override
          public String getId() {
            return "DebugLogSink";
          }

          @Override
          public Map<String, Object> getArguments() {
            return Map.of();
          }

          @Override
          public <T> T createSettings(final Class<T> settingsClass) {
            try {
              return settingsClass.getDeclaredConstructor().newInstance();
            } catch (final Exception e) {
              throw new IllegalStateException(e);
            }
          }
        };
    return new SinkContext() {
      @Override
      public MeterRegistry getMeterRegistry() {
        return meters;
      }

      @Override
      public Logger getLogger() {
        return LoggerFactory.getLogger("test.debug-log-sink");
      }

      @Override
      public InstantSource getClock() {
        return InstantSource.system();
      }

      @Override
      public SinkConfiguration getConfiguration() {
        return config;
      }

      @Override
      public int getPartitionId() {
        return 1;
      }

      @Override
      public SinkQueryService getQueryRepository() {
        return null;
      }

      @Override
      public void setRecordMatcher(final RecordMatcher matcher) {}
    };
  }

  @SuppressWarnings("unchecked")
  private static BusinessEventRecord<?> stubRecord(final long position) {
    return (BusinessEventRecord<?>)
        Proxy.newProxyInstance(
            BusinessEventRecord.class.getClassLoader(),
            new Class<?>[] {BusinessEventRecord.class},
            (proxy, method, args) -> {
              if ("getPosition".equals(method.getName())) {
                return position;
              }
              if ("toString".equals(method.getName())) {
                return "StubRecord(" + position + ")";
              }
              final var ret = method.getReturnType();
              if (ret == long.class) {
                return 0L;
              }
              if (ret == int.class) {
                return 0;
              }
              if (ret == boolean.class) {
                return false;
              }
              return null;
            });
  }
}
