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
package com.anyilanxin.orcheng.protocol.business.impl.record;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.StarterEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** Phase 2 协议层测试：5 个订阅/启动 Record 的 {@code eventDefinitionIndex} 默认值、往返与旧帧向后兼容。 */
class MultipleEventsProtocolPhase2Test {

  @Test
  void defaultsAndRoundTripsEventDefinitionIndexOnAllFiveRecords() {
    assertEquals(0, new MessageSubscriptionRecord().getEventDefinitionIndex());
    assertEquals(0, new SignalSubscriptionRecord().getEventDefinitionIndex());
    assertEquals(0, new TimerEventRecord().getEventDefinitionIndex());
    assertEquals(0, new ConditionalSubscriptionRecord().getEventDefinitionIndex());
    assertEquals(0, new StarterEventRecord().getEventDefinitionIndex());

    final MessageSubscriptionRecord msg =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(1L)
            .setMessageName("m1")
            .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
            .setEventDefinitionIndex(2);
    assertEquals(2, roundTrip(msg, new MessageSubscriptionRecord()).getEventDefinitionIndex());

    final SignalSubscriptionRecord sig =
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(2L)
            .setSignalName("s1")
            .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
            .setEventDefinitionIndex(3);
    final SignalSubscriptionRecord sigCopy = new SignalSubscriptionRecord();
    sigCopy.cloneFrom(sig);
    assertEquals(3, sigCopy.getEventDefinitionIndex());
    assertEquals(3, roundTrip(sig, new SignalSubscriptionRecord()).getEventDefinitionIndex());

    final TimerEventRecord timer =
        new TimerEventRecord()
            .setTimerId(3L)
            .setProcessDefinitionKey("p1")
            .setTimerElementType(TimerElementType.BOUNDARY_EVENT)
            .setState(TimerState.CREATED)
            .setEventDefinitionIndex(4);
    assertEquals(4, roundTrip(timer, new TimerEventRecord()).getEventDefinitionIndex());

    final ConditionalSubscriptionRecord cond =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(4L)
            .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
            .setConditionExpression("=a > 0")
            .setEventDefinitionIndex(5);
    final ConditionalSubscriptionRecord condCopy = new ConditionalSubscriptionRecord();
    condCopy.cloneFrom(cond);
    assertEquals(5, condCopy.getEventDefinitionIndex());
    assertEquals(5, roundTrip(cond, new ConditionalSubscriptionRecord()).getEventDefinitionIndex());

    final StarterEventRecord starter =
        new StarterEventRecord()
            .setStartEventId(5L)
            .setStartEventName("m1")
            .setActivityDefinitionKey("start1")
            .setType(StartEventType.MESSAGE)
            .setEventDefinitionIndex(6);
    assertEquals(6, roundTrip(starter, new StarterEventRecord()).getEventDefinitionIndex());
  }

  @Test
  void legacyFrameWithoutEventDefinitionIndexDecodesAsZero() {
    final LegacyIdFrame legacy = new LegacyIdFrame().setId(99L);
    final UnsafeBuffer buf = new UnsafeBuffer(new byte[legacy.getLength()]);
    legacy.write(buf, 0);

    final MessageSubscriptionRecord msg = new MessageSubscriptionRecord();
    msg.wrap(buf, 0, legacy.getLength());
    assertEquals(99L, msg.getMessageSubscriptionId());
    assertEquals(0, msg.getEventDefinitionIndex());

    final SignalSubscriptionRecord sig = new SignalSubscriptionRecord();
    sig.wrap(buf, 0, legacy.getLength());
    assertEquals(99L, sig.getSignalSubscriptionId());
    assertEquals(0, sig.getEventDefinitionIndex());

    final LegacyTimerFrame legacyTimer = new LegacyTimerFrame().setId(99L).setDefKey("pLegacy");
    final UnsafeBuffer timerBuf = new UnsafeBuffer(new byte[legacyTimer.getLength()]);
    legacyTimer.write(timerBuf, 0);
    final TimerEventRecord timer = new TimerEventRecord();
    timer.wrap(timerBuf, 0, legacyTimer.getLength());
    assertEquals(99L, timer.getTimerId());
    assertEquals("pLegacy", timer.getProcessDefinitionKey());
    assertEquals(0, timer.getEventDefinitionIndex());

    final ConditionalSubscriptionRecord cond = new ConditionalSubscriptionRecord();
    cond.wrap(buf, 0, legacy.getLength());
    assertEquals(99L, cond.getConditionalSubscriptionId());
    assertEquals(0, cond.getEventDefinitionIndex());

    final StarterEventRecord starter = new StarterEventRecord();
    starter.wrap(buf, 0, legacy.getLength());
    assertEquals(99L, starter.getStartEventId());
    assertEquals(0, starter.getEventDefinitionIndex());
  }

  private static <T extends UnpackedObject> T roundTrip(final T src, final T target) {
    final UnsafeBuffer buf = new UnsafeBuffer(new byte[src.getLength()]);
    src.write(buf, 0);
    target.wrap(buf, 0, src.getLength());
    return target;
  }

  @AutoDeclareProperties
  private static final class LegacyIdFrame extends UnpackedObject {
    private final LongProperty idProp = new LongProperty(1, "ID", -1);

    LegacyIdFrame() {
      super(1);
      declareProperty(idProp);
    }

    LegacyIdFrame setId(final long id) {
      idProp.setValue(id);
      return this;
    }
  }

  @AutoDeclareProperties
  private static final class LegacyTimerFrame extends UnpackedObject {
    private final LongProperty idProp = new LongProperty(1, "TIMER_ID", -1);
    private final StringProperty defKeyProp =
        new StringProperty(10, "PROCESS_DEFINITION_KEY");

    LegacyTimerFrame() {
      super(2);
      declareProperty(idProp).declareProperty(defKeyProp);
    }

    LegacyTimerFrame setId(final long id) {
      idProp.setValue(id);
      return this;
    }

    LegacyTimerFrame setDefKey(final String defKey) {
      defKeyProp.setValue(com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString(defKey));
      return this;
    }
  }
}
