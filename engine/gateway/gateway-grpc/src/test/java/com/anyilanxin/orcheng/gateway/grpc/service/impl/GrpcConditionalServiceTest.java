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
package com.anyilanxin.orcheng.gateway.grpc.service.impl;

import static com.anyilanxin.orcheng.broker.client.core.BrokerRequest.RANDOM_PARTITION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.client.ConditionalClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request.ConditionalEvaluateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceOuterClass;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Phase 2 条件开始事件 gRPC Unary 契约测试。 */
class GrpcConditionalServiceTest {

  @Test
  @SuppressWarnings("unchecked")
  void evaluateConditionalForwardsRequestAndReturnsReceipt() {
    final ConditionalClient client = mock(ConditionalClient.class);
    final GrpcConditionalServiceImpl service =
        new GrpcConditionalServiceImpl(client, mock(GrpcErrorHandle.class));

    final ConditionalEvaluateResponseRecord respRec =
        new ConditionalEvaluateResponseRecord()
            .setConditionalEvaluationId(3003L)
            .setTenantId("t1")
            .setProcessDefinitionKey("cond-start-proc");
    final BrokerResponse<ConditionalEvaluateResponseRecord> brokerResp = mock(BrokerResponse.class);
    when(brokerResp.isSuccess()).thenReturn(true);
    when(brokerResp.getValue()).thenReturn(respRec);
    when(client.evaluateConditional(any()))
        .thenReturn(CompletableFuture.completedFuture(brokerResp));

    final AtomicReference<ConditionalServiceOuterClass.ConditionalEvaluateResponse> out =
        new AtomicReference<>();
    service.evaluateConditional(
        ConditionalServiceOuterClass.ConditionalEvaluateRequest.newBuilder()
            .setTenantId("t1")
            .setProcessDefinitionKey("cond-start-proc")
            .setVariable("{\"amount\":150}")
            .build(),
        new StreamObserver<>() {
          @Override
          public void onNext(
              final ConditionalServiceOuterClass.ConditionalEvaluateResponse value) {
            out.set(value);
          }

          @Override
          public void onError(final Throwable t) {}

          @Override
          public void onCompleted() {}
        });

    final ArgumentCaptor<ConditionalEvaluateRequest> captor =
        ArgumentCaptor.forClass(ConditionalEvaluateRequest.class);
    verify(client).evaluateConditional(captor.capture());
    assertEquals(RANDOM_PARTITION, captor.getValue().partitionId());
    assertEquals("t1", captor.getValue().getValue().getTenantId());
    assertEquals("cond-start-proc", captor.getValue().getValue().getProcessDefinitionKey());
    assertEquals(
        150, ((Number) captor.getValue().getValue().getVariables().get("amount")).intValue());

    assertNotNull(out.get());
    assertEquals(3003L, out.get().getConditionalEvaluationId());
    assertEquals("t1", out.get().getTenantId());
    assertEquals("cond-start-proc", out.get().getProcessDefinitionKey());
  }
}
