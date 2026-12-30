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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.client.MessageClient;
import com.anyilanxin.orcheng.broker.client.business.client.SignalClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.SignalServiceOuterClass;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationResponseRecord;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Phase 3 gRPC Unary 契约与参数校验测试。 */
class GrpcMessageAndSignalServiceTest {

  @Test
  @SuppressWarnings("unchecked")
  void messageServiceRejectsBlankNameAndReturnsReceiptFields() {
    final MessageClient client = mock(MessageClient.class);
    final GrpcMessageServiceImpl service =
        new GrpcMessageServiceImpl(client, mock(GrpcErrorHandle.class));

    final AtomicReference<Throwable> err = new AtomicReference<>();
    service.messageCorrelation(
        MessageServiceOuterClass.MessageCorrelationRequest.newBuilder().setMessageName(" ").build(),
        capturingObserver(new AtomicReference<>(), err));
    assertTrue(err.get() instanceof StatusException se && se.getStatus().getCode() == Status.Code.INVALID_ARGUMENT);
    verify(client, never()).correlateMessage(any());

    final MessageCorrelationResponseRecord respRec =
        new MessageCorrelationResponseRecord()
            .setMessageCorrelationId(1001L)
            .setMessageName("orderMsg")
            .setCorrelationKey("ord-9")
            .setProcessInstanceId(77L)
            .setTenantId("t1");
    final BrokerResponse<MessageCorrelationResponseRecord> brokerResp = mock(BrokerResponse.class);
    when(brokerResp.isSuccess()).thenReturn(true);
    when(brokerResp.getValue()).thenReturn(respRec);
    when(client.correlateMessage(any())).thenReturn(CompletableFuture.completedFuture(brokerResp));

    final AtomicReference<MessageServiceOuterClass.MessageCorrelationResponse> out =
        new AtomicReference<>();
    service.messageCorrelation(
        MessageServiceOuterClass.MessageCorrelationRequest.newBuilder()
            .setMessageName("orderMsg")
            .setCorrelationKey("ord-9")
            .setProcessInstanceId(77L)
            .setTenantId("t1")
            .build(),
        capturingObserver(out, new AtomicReference<>()));
    assertNotNull(out.get());
    assertEquals(1001L, out.get().getMessageCorrelationId());
    assertEquals("orderMsg", out.get().getMessageName());
    assertEquals("ord-9", out.get().getCorrelationKey());
    assertEquals(77L, out.get().getProcessInstanceId());
    assertEquals("t1", out.get().getTenantId());
  }

  @Test
  @SuppressWarnings("unchecked")
  void signalServiceRejectsBlankNameAndReturnsReceiptFields() {
    final SignalClient client = mock(SignalClient.class);
    final GrpcSignalServiceImpl service =
        new GrpcSignalServiceImpl(client, mock(GrpcErrorHandle.class));

    final AtomicReference<Throwable> err = new AtomicReference<>();
    service.signalCorrelation(
        SignalServiceOuterClass.SignalCorrelationRequest.newBuilder().setSignalName("").build(),
        capturingObserver(new AtomicReference<>(), err));
    assertTrue(err.get() instanceof StatusException se && se.getStatus().getCode() == Status.Code.INVALID_ARGUMENT);
    verify(client, never()).correlateSignal(any());

    final SignalCorrelationResponseRecord respRec =
        new SignalCorrelationResponseRecord()
            .setSignalBroadcastId(2002L)
            .setSignalName("goSig")
            .setProcessInstanceId(88L)
            .setTenantId("t2");
    final BrokerResponse<SignalCorrelationResponseRecord> brokerResp = mock(BrokerResponse.class);
    when(brokerResp.isSuccess()).thenReturn(true);
    when(brokerResp.getValue()).thenReturn(respRec);
    when(client.correlateSignal(any())).thenReturn(CompletableFuture.completedFuture(brokerResp));

    final AtomicReference<SignalServiceOuterClass.SignalCorrelationResponse> out =
        new AtomicReference<>();
    service.signalCorrelation(
        SignalServiceOuterClass.SignalCorrelationRequest.newBuilder()
            .setSignalName("goSig")
            .setProcessInstanceId(88L)
            .setTenantId("t2")
            .build(),
        capturingObserver(out, new AtomicReference<>()));
    assertNotNull(out.get());
    assertEquals(2002L, out.get().getSignalBroadcastId());
    assertEquals("goSig", out.get().getSignalName());
    assertEquals(88L, out.get().getProcessInstanceId());
    assertEquals("t2", out.get().getTenantId());
  }

  private static <T> StreamObserver<T> capturingObserver(
      final AtomicReference<T> valueRef, final AtomicReference<Throwable> errorRef) {
    return new StreamObserver<>() {
      @Override
      public void onNext(final T value) {
        valueRef.set(value);
      }

      @Override
      public void onError(final Throwable t) {
        errorRef.set(t);
      }

      @Override
      public void onCompleted() {}
    };
  }
}
