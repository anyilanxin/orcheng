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
package com.anyilanxin.orcheng.protocol.business.impl.record;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.usertask.unclaim.UserTaskUnclaimRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.usertask.unclaim.UserTaskUnclaimResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.FormDefinitionState;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.usertask.CommandApiUserTaskValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.query.businessroute.BusinessRouteApiLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * 业务面 DefaultRecordValueMapper 注册完整性与边界校验测试（ENG-P0-20）。
 */
@DisplayName("DefaultRecordValueMapper 注册完整性与边界校验")
class DefaultRecordValueMapperTest {

  private static final Set<Class<? extends ValueLifeCycle>> UNUSED_RESERVED_DOMAINS =
      Set.of(FormDefinitionState.class, BusinessRouteApiLifeCycle.class);

  @Test
  @DisplayName("全量非预留 ValueLifeCycle 均已注册且可获取/复用")
  @SuppressWarnings("unchecked")
  void allActiveValueLifeCyclesAreRegistered() {
    final RecordValueMapper<UnifiedRecordValue> mapper = DefaultRecordValueMapper.getInstance();
    for (final Class<? extends ValueLifeCycle> enumClass : ValueLifeCycle.INTENT_CLASSES) {
      if (UNUSED_RESERVED_DOMAINS.contains(enumClass)) {
        continue;
      }
      for (final ValueLifeCycle lifeCycle : enumClass.getEnumConstants()) {
        if (lifeCycle == ValueLifeCycle.UNKNOWN || lifeCycle.recordIndex() < 0) {
          continue;
        }
        final UnifiedRecordValue instance = mapper.getValue(lifeCycle);
        final UnifiedRecordValue cached = mapper.getCacheValue(lifeCycle);
        assertThat(instance).as("getValue(%s)", lifeCycle).isNotNull();
        assertThat(cached).as("getCacheValue(%s)", lifeCycle).isNotNull();
      }
    }
  }

  @Test
  @DisplayName("UNCLAIM_REQUEST/UNCLAIM_RESPONSE 正确注册并可往返序列化")
  @SuppressWarnings("unchecked")
  void unclaimRecordsRegisteredAndRoundTrip() {
    final RecordValueMapper<UnifiedRecordValue> mapper = DefaultRecordValueMapper.getInstance();
    final UnifiedRecordValue req = mapper.getValue(CommandApiUserTaskValueLifeCycle.UNCLAIM_REQUEST);
    final UnifiedRecordValue resp =
        mapper.getValue(CommandApiUserTaskValueLifeCycle.UNCLAIM_RESPONSE);
    assertThat(req).isInstanceOf(UserTaskUnclaimRequestRecord.class);
    assertThat(resp).isInstanceOf(UserTaskUnclaimResponseRecord.class);

    final UserTaskUnclaimRequestRecord request = (UserTaskUnclaimRequestRecord) req;
    final UnifiedRecordValue reqCopy =
        mapper.copyValue(CommandApiUserTaskValueLifeCycle.UNCLAIM_REQUEST, request);
    assertThat(reqCopy).isInstanceOf(UserTaskUnclaimRequestRecord.class);
    assertThat(reqCopy.getLength()).isEqualTo(request.getLength());

    final UserTaskUnclaimResponseRecord response = (UserTaskUnclaimResponseRecord) resp;
    final UnifiedRecordValue respCopy =
        mapper.copyValue(CommandApiUserTaskValueLifeCycle.UNCLAIM_RESPONSE, response);
    assertThat(respCopy).isInstanceOf(UserTaskUnclaimResponseRecord.class);
    assertThat(respCopy.getLength()).isEqualTo(response.getLength());
  }

  @Test
  @DisplayName("null 与 UNKNOWN(-1) 及未注册槽位抛出明确异常")
  @SuppressWarnings("unchecked")
  void invalidLifeCycleThrowsExplicitException() {
    final RecordValueMapper<UnifiedRecordValue> mapper = DefaultRecordValueMapper.getInstance();
    assertThatThrownBy(() -> mapper.getValue(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> mapper.getCacheValue(null))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(ValueLifeCycle.UNKNOWN).isNotNull();
    assertThatThrownBy(() -> mapper.getValue(ValueLifeCycle.UNKNOWN))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("UNKNOWN");
    assertThatThrownBy(() -> mapper.getCacheValue(ValueLifeCycle.UNKNOWN))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("UNKNOWN");
    assertThatThrownBy(() -> mapper.getCacheValue(FormDefinitionState.CREATED))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("CREATED");
  }
}
