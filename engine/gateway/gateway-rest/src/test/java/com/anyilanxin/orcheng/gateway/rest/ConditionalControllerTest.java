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
package com.anyilanxin.orcheng.gateway.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.client.BusinessCommandClient;
import com.anyilanxin.orcheng.broker.client.business.client.ConditionalClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.gateway.rest.controller.ConditionalController;
import com.anyilanxin.orcheng.gateway.rest.controller.dto.ConditionalEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.service.impl.ConditionalServiceImpl;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** Phase 2 REST 条件开始事件评估契约测试。 */
class ConditionalControllerTest {

  @Test
  @SuppressWarnings("unchecked")
  void evaluateReturnsAsyncReceiptVo() {
    final BusinessCommandClient clients = mock(BusinessCommandClient.class);
    final ConditionalClient conditionalClient = mock(ConditionalClient.class);
    when(clients.conditional()).thenReturn(conditionalClient);

    final ConditionalEvaluateResponseRecord respRec =
        new ConditionalEvaluateResponseRecord()
            .setConditionalEvaluationId(4004L)
            .setTenantId("t1")
            .setProcessDefinitionKey("cond-proc");
    final BrokerResponse<ConditionalEvaluateResponseRecord> brokerResp = mock(BrokerResponse.class);
    when(brokerResp.isSuccess()).thenReturn(true);
    when(brokerResp.getValue()).thenReturn(respRec);
    when(conditionalClient.evaluateConditional(any()))
        .thenReturn(CompletableFuture.completedFuture(brokerResp));

    final ConditionalController controller =
        new ConditionalController(new ConditionalServiceImpl(clients));
    final var result =
        controller
            .evaluate(new ConditionalEvaluateDto("t1", "cond-proc", "{\"flag\":true}"))
            .block();
    assertNotNull(result);
    assertEquals(0, result.code());
    assertEquals(4004L, result.data().conditionalEvaluationId());
    assertEquals("t1", result.data().tenantId());
    assertEquals("cond-proc", result.data().processDefinitionKey());
  }
}
