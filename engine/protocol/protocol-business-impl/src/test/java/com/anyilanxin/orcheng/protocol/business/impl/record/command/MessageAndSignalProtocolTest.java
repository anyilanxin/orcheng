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
package com.anyilanxin.orcheng.protocol.business.impl.record.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.protocol.business.RecordProcessIndex;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.message.CommandApiMessageValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.signal.CommandApiSignalValueLifeCycle;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** Phase 0 协议层回归测试：wire 值唯一性与往返、INTENT_CLASSES 登记、默认值与注解契约。 */
class MessageAndSignalProtocolTest {

  @Test
  void messageSubscriptionLifeCycleHasUniqueValuesAndRoundTrips() {
    assertRoundTrip(
        MessageSubscriptionLifeCycle.values(),
        MessageSubscriptionLifeCycle.NULL_VAL,
        MessageSubscriptionLifeCycle::from,
        MessageSubscriptionLifeCycle::fromValue);
  }

  @Test
  void messageDistributeCorrelateLifeCycleHasUniqueValuesAndRoundTrips() {
    assertRoundTrip(
        MessageDistributeCorrelateLifeCycle.values(),
        MessageDistributeCorrelateLifeCycle.NULL_VAL,
        MessageDistributeCorrelateLifeCycle::from,
        MessageDistributeCorrelateLifeCycle::fromValue);
  }

  @Test
  void signalDistributeCorrelateLifeCycleHasUniqueValuesAndRoundTrips() {
    assertRoundTrip(
        SignalDistributeCorrelateLifeCycle.values(),
        SignalDistributeCorrelateLifeCycle.NULL_VAL,
        SignalDistributeCorrelateLifeCycle::from,
        SignalDistributeCorrelateLifeCycle::fromValue);
  }

  @Test
  void signalSubscriptionLifeCycleHasUniqueValuesAndRoundTrips() {
    assertRoundTrip(
        SignalSubscriptionLifeCycle.values(),
        SignalSubscriptionLifeCycle.NULL_VAL,
        SignalSubscriptionLifeCycle::from,
        SignalSubscriptionLifeCycle::fromValue);
  }

  @Test
  void messageAndSignalApiLifeCyclesRegisteredAndRoundTrip() {
    assertTrue(ValueLifeCycle.INTENT_CLASSES.contains(CommandApiSignalValueLifeCycle.class));
    assertTrue(ValueLifeCycle.INTENT_CLASSES.contains(CommandApiMessageValueLifeCycle.class));

    for (final CommandApiMessageValueLifeCycle c : CommandApiMessageValueLifeCycle.values()) {
      assertEquals(c, ValueLifeCycle.fromProtocolValue(ValueType.MESSAGE_SUBSCRIPTION_API, c.value()));
    }
    for (final CommandApiSignalValueLifeCycle c : CommandApiSignalValueLifeCycle.values()) {
      assertEquals(c, ValueLifeCycle.fromProtocolValue(ValueType.SIGNAL_SUBSCRIPTION_API, c.value()));
    }
  }

  @Test
  void processIndexesAreUniqueAcrossMessageAndSignalEnums() {
    final Set<Short> seen = new HashSet<>();
    final List<ValueLifeCycle[]> groups =
        List.of(
            MessageSubscriptionLifeCycle.values(),
            MessageDistributeCorrelateLifeCycle.values(),
            SignalSubscriptionLifeCycle.values(),
            SignalDistributeCorrelateLifeCycle.values(),
            CommandApiMessageValueLifeCycle.values(),
            CommandApiSignalValueLifeCycle.values());
    for (final ValueLifeCycle[] values : groups) {
      for (final ValueLifeCycle value : values) {
        final short idx = value.processIndex();
        if (idx != RecordProcessIndex.NOT_PROCESS_INDEX) {
          assertTrue(seen.add(idx), "Duplicate processIndex " + idx + " on " + value);
        }
      }
    }
  }

  @Test
  void recordDefaultsAndAnnotationsMatchContract() throws Exception {
    final SignalSubscriptionRecord signalRecord = new SignalSubscriptionRecord();
    assertEquals(SignalSubscriptionType.NULL, signalRecord.getSignalType());

    final Method getter = MessageSubscriptionRecord.class.getMethod("getMessageNameBuffer");
    final JsonIgnore annotation = getter.getAnnotation(JsonIgnore.class);
    assertNotNull(annotation, "getMessageNameBuffer must be annotated with @JsonIgnore");
    assertTrue(annotation.value());

    final MessageDistributeCorrelateRecord msgCorrelate = new MessageDistributeCorrelateRecord();
    assertEquals(-1L, msgCorrelate.getProcessInstanceId());
    msgCorrelate.setProcessInstanceId(42L);
    assertEquals(42L, msgCorrelate.getProcessInstanceId());

    final SignalDistributeCorrelateRecord sigCorrelate = new SignalDistributeCorrelateRecord();
    assertEquals(-1L, sigCorrelate.getProcessInstanceId());
    sigCorrelate.setProcessInstanceId(99L);
    assertEquals(99L, sigCorrelate.getProcessInstanceId());

    final SignalCorrelationResponseRecord sigResponse = new SignalCorrelationResponseRecord();
    assertEquals(-1L, sigResponse.getSignalBroadcastId());
    sigResponse.setSignalBroadcastId(12345L);
    assertEquals(12345L, sigResponse.getSignalBroadcastId());

    final MessageCorrelationResponseRecord msgResponse = new MessageCorrelationResponseRecord();
    assertEquals(-1L, msgResponse.getMessageCorrelationId());
    msgResponse.setMessageCorrelationId(67890L);
    assertEquals(67890L, msgResponse.getMessageCorrelationId());
  }

  private static <E extends Enum<E> & ValueLifeCycle> void assertRoundTrip(
      final E[] values,
      final E nullVal,
      final Function<Short, ValueLifeCycle> from,
      final Function<Short, E> fromValue) {
    final Set<Short> seenValues = new HashSet<>();
    for (final E constant : values) {
      assertTrue(
          seenValues.add(constant.value()),
          "Duplicate wire value " + constant.value() + " on " + constant);
      assertEquals(constant, fromValue.apply(constant.value()), "fromValue failed for " + constant);
      if (constant != nullVal) {
        assertEquals(constant, from.apply(constant.value()), "from failed for " + constant);
        assertEquals(
            constant,
            ValueLifeCycle.fromProtocolValue(constant.getValueType(), constant.value()),
            "ValueLifeCycle.fromProtocolValue failed for " + constant);
      }
    }
  }
}
