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
package com.anyilanxin.orcheng.gateway.grpc.service.impl;

import static com.anyilanxin.orcheng.gateway.grpc.utils.RequestUtil.ensureJsonSet;

import com.anyilanxin.orcheng.broker.client.business.client.DecisionClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.decision.request.DecisionEvaluateRequest;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.service.DecisionServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.DecisionServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateResponseRecord;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/**
 * 独立决策评估 gRPC 服务实现。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class GrpcDecisionServiceImpl extends DecisionServiceGrpc.DecisionServiceImplBase
    implements GrpcService {
  private final DecisionClient commands;
  private final GrpcErrorHandle handle;

  public GrpcDecisionServiceImpl(final DecisionClient commands, final GrpcErrorHandle handle) {
    this.commands = commands;
    this.handle = handle;
  }

  @Override
  public String getServiceName() {
    return "Decision Service";
  }

  @Override
  public void evaluateDecision(
      final DecisionServiceOuterClass.EvaluateDecisionRequest request,
      final StreamObserver<DecisionServiceOuterClass.EvaluateDecisionResponse> responseObserver) {
    final long decisionDefinitionId = request.getDecisionDefinitionId();
    final String decisionDefinitionKey = request.getDecisionDefinitionKey();
    if (decisionDefinitionId <= 0
        && (decisionDefinitionKey == null || decisionDefinitionKey.isBlank())) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT
              .withDescription("Either decisionDefinitionId or decisionDefinitionKey is required")
              .asRuntimeException());
      return;
    }

    final DecisionEvaluateRequest brokerRequest;
    try {
      brokerRequest =
          new DecisionEvaluateRequest().setVariables(ensureJsonSet(request.getVariables()));
    } catch (final RuntimeException e) {
      responseObserver.onError(handle.error(responseObserver, e));
      return;
    }
    if (decisionDefinitionId > 0) {
      brokerRequest.setDecisionDefinitionId(decisionDefinitionId);
    }
    if (decisionDefinitionKey != null && !decisionDefinitionKey.isBlank()) {
      brokerRequest.setDecisionDefinitionKey(decisionDefinitionKey);
    }
    if (request.getVersion() > 0) {
      brokerRequest.setVersion(request.getVersion());
    }
    if (!request.getVersionTag().isBlank()) {
      brokerRequest.setVersionTag(request.getVersionTag());
    }
    if (!request.getTenantId().isBlank()) {
      brokerRequest.setTenantId(request.getTenantId());
    }

    commands
        .evaluateDecision(brokerRequest)
        .whenComplete(
            (brokerResponse, throwable) -> {
              if (throwable != null) {
                responseObserver.onError(handle.error(responseObserver, throwable));
              } else if (brokerResponse.isSuccess()) {
                final DecisionEvaluateResponseRecord value = brokerResponse.getValue();
                try {
                  final DecisionServiceOuterClass.EvaluateDecisionResponse response =
                      DecisionServiceOuterClass.EvaluateDecisionResponse.newBuilder()
                          .setDecisionEvaluationId(value.getDecisionEvaluationId())
                          .setDecisionDefinitionId(value.getDecisionDefinitionId())
                          .setDecisionDefinitionKey(value.getDecisionDefinitionKey())
                          .setDecisionDefinitionName(value.getDecisionDefinitionName())
                          .setDecisionDefinitionVersion(value.getDecisionDefinitionVersion())
                          .setDecisionRequirementDefinitionId(
                              value.getDecisionRequirementDefinitionId())
                          .setDecisionRequirementDefinitionKey(
                              value.getDecisionRequirementDefinitionKey())
                          .setDecisionOutputJson(value.getDecisionOutputJson())
                          .setEvaluatedDecisionsJson(value.getEvaluatedDecisionsJson())
                          .setTraceTruncated(value.isTraceTruncated())
                          .setFailedDecisionKey(value.getFailedDecisionKey())
                          .setFailureMessage(value.getFailureMessage())
                          .build();
                  responseObserver.onNext(response);
                  responseObserver.onCompleted();
                } catch (final Exception e) {
                  responseObserver.onError(handle.error(responseObserver, e));
                } finally {
                  value.reset();
                }
              } else {
                responseObserver.onError(handle.error(responseObserver, brokerResponse));
              }
            });
  }
}
