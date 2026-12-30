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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** Phase 1 条件事件协议枚举与 Record 往返测试。 */
class ConditionalProtocolPhase1Test {

  @Test
  void lifecyclesRoundTripViaValueTypeAndWireValues() {
    for (final ConditionalSubscriptionLifeCycle lc : ConditionalSubscriptionLifeCycle.values()) {
      if (lc == ConditionalSubscriptionLifeCycle.NULL_VAL) {
        continue;
      }
      assertEquals(lc, ValueLifeCycle.fromProtocolValue(ValueType.CONDITIONAL_SUBSCRIPTION, lc.value()));
      assertEquals(lc, ConditionalSubscriptionLifeCycle.fromValue(lc.value()));
      assertTrue(lc.isEvent());
    }
    assertEquals(
        ConditionalEvaluateLifeCycle.EVALUATE,
        ValueLifeCycle.fromProtocolValue(
            ValueType.CONDITIONAL_EVALUATE, ConditionalEvaluateLifeCycle.EVALUATE.value()));
    assertEquals(
        ValueType.CONDITIONAL_SUBSCRIPTION,
        ValueType.valueOf(ValueType.CONDITIONAL_SUBSCRIPTION.getValue()));
    assertEquals(
        ValueType.CONDITIONAL_EVALUATE,
        ValueType.valueOf(ValueType.CONDITIONAL_EVALUATE.getValue()));
    assertTrue(
        DefaultRecordValueMapper.getInstance().getValue(ConditionalSubscriptionLifeCycle.CREATED)
            instanceof ConditionalSubscriptionRecord);
    assertTrue(
        DefaultRecordValueMapper.getInstance().getValue(ConditionalEvaluateLifeCycle.EVALUATE)
            instanceof ConditionalEvaluateRecord);
  }

  @Test
  void recordsRoundTripThroughStructpackBuffer() {
    final ConditionalSubscriptionRecord sub =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(101L)
            .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
            .setInterrupting(false)
            .setLastEvaluated(true)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("cond-proc")
            .setProcessInstanceId(200L)
            .setActivityDefinitionKey("b-cond")
            .setActivityInstanceId(300L)
            .setConditionExpression("amount > 100")
            .setTenantId("t1");
    final UnsafeBuffer subBuf = new UnsafeBuffer(new byte[sub.getLength()]);
    sub.write(subBuf, 0);
    final ConditionalSubscriptionRecord subDecoded = new ConditionalSubscriptionRecord();
    subDecoded.wrap(subBuf, 0, sub.getLength());
    assertEquals(101L, subDecoded.getConditionalSubscriptionId());
    assertEquals(ConditionalSubscriptionType.BOUNDARY_EVENT, subDecoded.getSubscriptionType());
    assertEquals(false, subDecoded.isInterrupting());
    assertEquals(true, subDecoded.isLastEvaluated());
    assertEquals(10L, subDecoded.getProcessDefinitionId());
    assertEquals("cond-proc", subDecoded.getProcessDefinitionKey());
    assertEquals(200L, subDecoded.getProcessInstanceId());
    assertEquals("b-cond", subDecoded.getActivityDefinitionKey());
    assertEquals(300L, subDecoded.getActivityInstanceId());
    assertEquals("amount > 100", subDecoded.getConditionExpression());
    assertEquals("t1", subDecoded.getTenantId());

    final ConditionalEvaluateRecord eval =
        new ConditionalEvaluateRecord()
            .setProcessInstanceId(200L)
            .setChangedScopeId(300L)
            .setChangedVarKeys(List.of("amount", "status"))
            .setTenantId("t1");
    final UnsafeBuffer evalBuf = new UnsafeBuffer(new byte[eval.getLength()]);
    eval.write(evalBuf, 0);
    final ConditionalEvaluateRecord evalDecoded = new ConditionalEvaluateRecord();
    evalDecoded.wrap(evalBuf, 0, eval.getLength());
    assertEquals(200L, evalDecoded.getProcessInstanceId());
    assertEquals(300L, evalDecoded.getChangedScopeId());
    assertEquals(List.of("amount", "status"), evalDecoded.getChangedVarKeys());
    assertEquals("t1", evalDecoded.getTenantId());
  }
}
