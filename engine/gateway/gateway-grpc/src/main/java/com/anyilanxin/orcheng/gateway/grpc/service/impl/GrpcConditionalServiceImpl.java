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

import com.anyilanxin.orcheng.broker.client.business.client.ConditionalClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request.ConditionalEvaluateRequest;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import io.grpc.stub.StreamObserver;

/** 条件开始事件外部评估 gRPC 服务实现。 */
public class GrpcConditionalServiceImpl extends ConditionalServiceGrpc.ConditionalServiceImplBase
    implements GrpcService {
  private final ConditionalClient commands;
  private final GrpcErrorHandle handle;

  public GrpcConditionalServiceImpl(
      final ConditionalClient commands, final GrpcErrorHandle handle) {
    this.commands = commands;
    this.handle = handle;
  }

  @Override
  public String getServiceName() {
    return "Conditional Service";
  }

  @Override
  public void evaluateConditional(
      final ConditionalServiceOuterClass.ConditionalEvaluateRequest request,
      final StreamObserver<ConditionalServiceOuterClass.ConditionalEvaluateResponse>
          responseObserver) {
    final ConditionalEvaluateRequest brokerRequest = new ConditionalEvaluateRequest();
    brokerRequest
        .setTenantId(request.getTenantId())
        .setProcessDefinitionKey(request.getProcessDefinitionKey())
        .setVariable(ensureJsonSet(request.getVariable()))
        .setPartitionId(RANDOM_PARTITION);
    commands
        .evaluateConditional(brokerRequest)
        .whenComplete(
            (response, throwable) -> {
              if (throwable != null) {
                responseObserver.onError(handle.error(responseObserver, throwable));
                return;
              }
              if (!response.isSuccess()) {
                responseObserver.onError(handle.error(responseObserver, response));
                return;
              }
              final ConditionalServiceOuterClass.ConditionalEvaluateResponse.Builder builder =
                  ConditionalServiceOuterClass.ConditionalEvaluateResponse.newBuilder();
              final ConditionalEvaluateResponseRecord resp = response.getValue();
              if (resp != null) {
                builder
                    .setConditionalEvaluationId(resp.getConditionalEvaluationId())
                    .setTenantId(resp.getTenantId())
                    .setProcessDefinitionKey(resp.getProcessDefinitionKey());
              }
              responseObserver.onNext(builder.build());
              responseObserver.onCompleted();
            });
  }
}
