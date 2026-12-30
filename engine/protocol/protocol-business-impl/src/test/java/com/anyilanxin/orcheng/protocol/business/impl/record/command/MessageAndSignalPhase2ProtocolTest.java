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

import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** Phase 2 协议回归测试：EVENT_SUB_PROCESS 尾部追加保持既有 ordinal 不变且支持序列化往返。 */
class MessageAndSignalPhase2ProtocolTest {

  @Test
  void subscriptionTypesPreserveOrdinalsAndRoundTripEventSubProcess() {
    assertEquals(0, MessageSubscriptionType.NULL.ordinal());
    assertEquals(1, MessageSubscriptionType.PROCESS_START_EVENT.ordinal());
    assertEquals(2, MessageSubscriptionType.ACTIVITY.ordinal());
    assertEquals(3, MessageSubscriptionType.BOUNDARY_EVENT.ordinal());
    assertEquals(4, MessageSubscriptionType.EVENT_SUB_PROCESS.ordinal());

    assertEquals(0, SignalSubscriptionType.PROCESS_START_EVENT.ordinal());
    assertEquals(1, SignalSubscriptionType.ACTIVITY.ordinal());
    assertEquals(2, SignalSubscriptionType.BOUNDARY_EVENT.ordinal());
    assertEquals(3, SignalSubscriptionType.NULL.ordinal());
    assertEquals(4, SignalSubscriptionType.EVENT_SUB_PROCESS.ordinal());

    final MessageSubscriptionRecord msg =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(11L)
            .setMessageType(MessageSubscriptionType.EVENT_SUB_PROCESS)
            .setMessageName("espMsg")
            .setCorrelationKey("k1")
            .setInterrupting(false);
    final UnsafeBuffer buf = new UnsafeBuffer(new byte[msg.getLength()]);
    msg.write(buf, 0);
    final MessageSubscriptionRecord msgCopy = new MessageSubscriptionRecord();
    msgCopy.wrap(buf, 0, msg.getLength());
    assertEquals(MessageSubscriptionType.EVENT_SUB_PROCESS, msgCopy.getMessageType());
    assertEquals("espMsg", msgCopy.getMessageName());

    final SignalSubscriptionRecord sig =
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(22L)
            .setSignalType(SignalSubscriptionType.EVENT_SUB_PROCESS)
            .setSignalName("espSig")
            .setInterrupting(true);
    final UnsafeBuffer sbuf = new UnsafeBuffer(new byte[sig.getLength()]);
    sig.write(sbuf, 0);
    final SignalSubscriptionRecord sigCopy = new SignalSubscriptionRecord();
    sigCopy.wrap(sbuf, 0, sig.getLength());
    assertEquals(SignalSubscriptionType.EVENT_SUB_PROCESS, sigCopy.getSignalType());
    assertEquals("espSig", sigCopy.getSignalName());
  }
}
