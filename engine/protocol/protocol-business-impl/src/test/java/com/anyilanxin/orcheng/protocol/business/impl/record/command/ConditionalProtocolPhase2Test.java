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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalStartEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalStartEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;
import java.util.Map;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** Phase 2 条件开始事件与外部评估 API 协议往返测试。 */
class ConditionalProtocolPhase2Test {

  @Test
  void phase2ValueTypesAndLifecyclesAreContiguousAndReversible() {
    assertEquals(StartEventType.CONDITIONAL, StartEventType.values()[3]);

    assertEquals(
        ValueType.CONDITIONAL_API, ValueType.valueOf(ValueType.CONDITIONAL_API.getValue()));
    assertEquals(
        ValueType.CONDITIONAL_START_EVALUATE,
        ValueType.valueOf(ValueType.CONDITIONAL_START_EVALUATE.getValue()));

    // ConditionalSubscriptionLifeCycle 266..271 连续
    assertEquals(266, ConditionalSubscriptionLifeCycle.CREATED.processIndex());
    assertEquals(267, ConditionalSubscriptionLifeCycle.UPDATED.processIndex());
    assertEquals(268, ConditionalSubscriptionLifeCycle.TRIGGERED.processIndex());
    assertEquals(269, ConditionalSubscriptionLifeCycle.CANCELED.processIndex());
    assertEquals(270, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED.processIndex());
    assertEquals(271, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED.processIndex());
    assertEquals(272, ConditionalEvaluateLifeCycle.EVALUATE.processIndex());
    assertEquals(273, CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST.processIndex());
    assertEquals(274, ConditionalStartEvaluateLifeCycle.EVALUATE.processIndex());

    assertEquals(
        CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST,
        ValueLifeCycle.fromProtocolValue(
            ValueType.CONDITIONAL_API,
            CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST.value()));
    assertEquals(
        CommandApiConditionalValueLifeCycle.EVALUATE_RESPONSE,
        ValueLifeCycle.fromProtocolValue(
            ValueType.CONDITIONAL_API,
            CommandApiConditionalValueLifeCycle.EVALUATE_RESPONSE.value()));
    assertEquals(
        ConditionalStartEvaluateLifeCycle.EVALUATE,
        ValueLifeCycle.fromProtocolValue(
            ValueType.CONDITIONAL_START_EVALUATE,
            ConditionalStartEvaluateLifeCycle.EVALUATE.value()));
    assertFalse(ConditionalStartEvaluateLifeCycle.EVALUATE.isEvent());

    assertTrue(
        DefaultRecordValueMapper.getInstance()
                .getValue(CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST)
            instanceof ConditionalEvaluateRequestRecord);
    assertTrue(
        DefaultRecordValueMapper.getInstance()
                .getValue(CommandApiConditionalValueLifeCycle.EVALUATE_RESPONSE)
            instanceof ConditionalEvaluateResponseRecord);
    assertTrue(
        DefaultRecordValueMapper.getInstance()
                .getValue(ConditionalStartEvaluateLifeCycle.EVALUATE)
            instanceof ConditionalStartEvaluateRecord);
  }

  @Test
  void phase2RecordsRoundTripThroughStructpack() {
    final ConditionalEvaluateRequestRecord req =
        new ConditionalEvaluateRequestRecord()
            .setTenantId("t1")
            .setProcessDefinitionKey("order-start")
            .setVariables(Map.of("amount", 250, "vip", true));
    final UnsafeBuffer reqBuf = new UnsafeBuffer(new byte[req.getLength()]);
    req.write(reqBuf, 0);
    final ConditionalEvaluateRequestRecord reqOut = new ConditionalEvaluateRequestRecord();
    reqOut.wrap(reqBuf, 0, req.getLength());
    assertEquals("t1", reqOut.getTenantId());
    assertEquals("order-start", reqOut.getProcessDefinitionKey());
    assertEquals(250, ((Number) reqOut.getVariables().get("amount")).intValue());
    assertEquals(true, reqOut.getVariables().get("vip"));

    final ConditionalEvaluateResponseRecord resp =
        new ConditionalEvaluateResponseRecord()
            .setConditionalEvaluationId(9001L)
            .setTenantId("t1")
            .setProcessDefinitionKey("order-start");
    final UnsafeBuffer respBuf = new UnsafeBuffer(new byte[resp.getLength()]);
    resp.write(respBuf, 0);
    final ConditionalEvaluateResponseRecord respOut = new ConditionalEvaluateResponseRecord();
    respOut.wrap(respBuf, 0, resp.getLength());
    assertEquals(9001L, respOut.getConditionalEvaluationId());
    assertEquals("t1", respOut.getTenantId());
    assertEquals("order-start", respOut.getProcessDefinitionKey());

    final ConditionalStartEvaluateRecord cmd =
        new ConditionalStartEvaluateRecord()
            .setConditionalEvaluationId(9002L)
            .setTenantId("t2")
            .setProcessDefinitionKey("risk-start")
            .setVariables(Map.of("score", 85));
    final UnsafeBuffer cmdBuf = new UnsafeBuffer(new byte[cmd.getLength()]);
    cmd.write(cmdBuf, 0);
    final ConditionalStartEvaluateRecord cmdOut = new ConditionalStartEvaluateRecord();
    cmdOut.wrap(cmdBuf, 0, cmd.getLength());
    assertEquals(9002L, cmdOut.getConditionalEvaluationId());
    assertEquals("t2", cmdOut.getTenantId());
    assertEquals("risk-start", cmdOut.getProcessDefinitionKey());
    assertEquals(85, ((Number) cmdOut.getVariables().get("score")).intValue());
  }
}
