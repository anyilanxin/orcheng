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
import static com.anyilanxin.orcheng.gateway.grpc.utils.RequestUtil.ensureJsonSet;

import com.anyilanxin.orcheng.broker.client.business.client.MessageClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.message.request.MessageCorrelationRequest;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceOuterClass;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;

/**
 * 消息 gRPC 服务实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class GrpcMessageServiceImpl extends MessageServiceGrpc.MessageServiceImplBase
    implements GrpcService {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_GRPC;
  private final MessageClient commands;
  private final GrpcErrorHandle handle;

  public GrpcMessageServiceImpl(final MessageClient commands, final GrpcErrorHandle handle) {
    this.commands = commands;
    this.handle = handle;
  }

  @Override
  public String getServiceName() {
    return "Message Service";
  }

  @Override
  public void messageCorrelation(
      final MessageServiceOuterClass.MessageCorrelationRequest request,
      final StreamObserver<MessageServiceOuterClass.MessageCorrelationResponse> responseObserver) {
    final String messageName = request.getMessageName();
    if (messageName == null || messageName.isBlank()) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription("messageName must not be blank").asException());
      return;
    }
    final MessageCorrelationRequest requestCorrelation = new MessageCorrelationRequest(messageName);
    requestCorrelation
        .setTenantId(request.getTenantId())
        .setCorrelationKey(request.getCorrelationKey())
        .setProcessInstanceId(request.getProcessInstanceId())
        .setVariable(ensureJsonSet(request.getVariable()));
    if (request.getProcessInstanceId() <= 0) {
      requestCorrelation.setPartitionId(RANDOM_PARTITION);
    }
    commands
        .correlateMessage(requestCorrelation)
        .whenComplete(
            (correlationResponse, messageThrowable) -> {
              if (messageThrowable != null) {
                responseObserver.onError(handle.error(responseObserver, messageThrowable));
              } else {
                if (correlationResponse.isSuccess()) {
                  final MessageServiceOuterClass.MessageCorrelationResponse.Builder builder =
                      MessageServiceOuterClass.MessageCorrelationResponse.newBuilder();
                  final MessageCorrelationResponseRecord resp = correlationResponse.getValue();
                  if (resp != null) {
                    builder
                        .setMessageCorrelationId(resp.getMessageCorrelationId())
                        .setMessageName(resp.getMessageName())
                        .setCorrelationKey(resp.getCorrelationKey())
                        .setProcessInstanceId(resp.getProcessInstanceId())
                        .setTenantId(resp.getTenantId());
                  }
                  responseObserver.onNext(builder.build());
                  responseObserver.onCompleted();
                } else {
                  responseObserver.onError(handle.error(responseObserver, correlationResponse));
                }
              }
            });
  }
}
