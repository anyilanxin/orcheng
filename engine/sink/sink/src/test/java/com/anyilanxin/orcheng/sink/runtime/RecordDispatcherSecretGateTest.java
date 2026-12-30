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
package com.anyilanxin.orcheng.sink.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.sink.metrics.SinkMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.InstantSource;
import java.util.List;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * 密钥值域硬闸：SECRET/SECRET_API 记录在进入任何 sink 槽位之前被引擎侧短路（skipped 指标可观测），
 * 普通值域不受影响。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class RecordDispatcherSecretGateTest {

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final SinkMetrics metrics = new SinkMetrics(registry);
  private final RecordDispatcher dispatcher =
      new RecordDispatcher(metrics, List.of(), 1, InstantSource.system());

  @Test
  @DisplayName("SECRET 记录被闸：不投递、计 skipped")
  void secretRecordsAreGated() {
    dispatcher.wrap(entry(SecretLifeCycle.DEPLOYED, new SecretRecord()));
    assertThat(dispatcher.dispatch()).isTrue();
    assertThat(skippedCount(ValueType.SECRET)).isEqualTo(1.0);
  }

  @Test
  @DisplayName("SECRET_API 记录同样被闸")
  void secretApiRecordsAreGated() {
    dispatcher.wrap(
        entry(CommandApiSecretValueLifeCycle.DEPLOY_REQUEST, new SecretDeployRequestRecord()));
    assertThat(dispatcher.dispatch()).isTrue();
    assertThat(skippedCount(ValueType.SECRET_API)).isEqualTo(1.0);
  }

  @Test
  @DisplayName("普通值域不受硬闸影响（不产生 skipped 计数）")
  void normalRecordsAreNotGated() {
    dispatcher.wrap(entry(DeploymentLifeCycle.CREATED, new DeploymentRecord()));
    assertThat(dispatcher.dispatch()).isTrue();
    assertThat(skippedCount(ValueType.SECRET)).isZero();
    assertThat(skippedCount(ValueType.SECRET_API)).isZero();
    assertThat(skippedCount(ValueType.DEPLOYMENT)).isZero();
  }

  private double skippedCount(final ValueType valueType) {
    final var counter =
        registry
            .find("orcheng.sink.records")
            .tag("action", "skipped")
            .tag("valueType", valueType.name())
            .counter();
    return counter == null ? 0.0 : counter.count();
  }

  /** 以真实 RecordMetadata + Record 编码构造日志条目（闸前记录需真实值体） */
  private static LoggedEntry entry(final ValueLifeCycle lifeCycle, final UnifiedRecordValue<?> value) {
    final RecordMetadata metadata = new RecordMetadata();
    metadata
        .recordType(RecordType.EVENT)
        .valueType(lifeCycle.getValueType())
        .valueLifeCycle(lifeCycle);
    final var buffer = new ExpandableArrayBuffer(metadata.getLength());
    metadata.write(buffer, 0);
    final var valueBuffer = new ExpandableArrayBuffer(value.getLength());
    value.write(valueBuffer, 0);
    final var wrappedValue = new UnsafeBuffer(valueBuffer, 0, valueBuffer.capacity());
    final var wrapped = new UnsafeBuffer(buffer, 0, metadata.getLength());
    return new LoggedEntry() {
      @Override
      public long getPosition() {
        return 1;
      }

      @Override
      public long getSourcePosition() {
        return -1;
      }

      @Override
      public long getKey() {
        return -1;
      }

      @Override
      public long getTimestamp() {
        return 0;
      }

      @Override
      public boolean isSkipProcessing() {
        return false;
      }

      @Override
      public org.agrona.DirectBuffer getMetadata() {
        return wrapped;
      }

      @Override
      public int getMetadataOffset() {
        return 0;
      }

      @Override
      public int getMetadataLength() {
        return wrapped.capacity();
      }

      @Override
      public org.agrona.DirectBuffer getValue() {
        return wrappedValue;
      }

      @Override
      public int getValueOffset() {
        return 0;
      }

      @Override
      public int getValueLength() {
        return wrappedValue.capacity();
      }
    };
  }
}
