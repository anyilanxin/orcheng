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
package com.anyilanxin.orcheng.broker.client.business.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.client.impl.DefaultBusinessCommandClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request.ConditionalEvaluateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** Phase 2 broker-client 条件开始事件客户端契约测试。 */
class ConditionalClientTest {

  @Test
  @SuppressWarnings("unchecked")
  void businessCommandClientWiresConditionalClientAndDispatchesWithRetry() {
    final BrokerClient brokerClient = mock(BrokerClient.class);
    final CompletableFuture<BrokerResponse<ConditionalEvaluateResponseRecord>> expected =
        new CompletableFuture<>();
    final ConditionalEvaluateRequest request =
        new ConditionalEvaluateRequest()
            .setTenantId("t1")
            .setProcessDefinitionKey("cond-proc")
            .setVariable(Map.of("amount", 120));

    when(brokerClient.sendRequestWithRetry(request))
        .thenAnswer(_ -> expected);

    final BusinessCommandClient clients = new DefaultBusinessCommandClient(brokerClient);
    final CompletableFuture<BrokerResponse<ConditionalEvaluateResponseRecord>> actual =
        clients.conditional().evaluateConditional(request);

    assertSame(expected, actual);
    assertEquals(ValueType.CONDITIONAL_API.getValue(), request.valueType());
    assertEquals(
        CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST.value(), request.lifeCycle());
    assertEquals("t1", request.getValue().getTenantId());
    assertEquals("cond-proc", request.getValue().getProcessDefinitionKey());
    assertEquals(120, ((Number) request.getValue().getVariables().get("amount")).intValue());
    verify(brokerClient).sendRequestWithRetry(request);
  }
}
