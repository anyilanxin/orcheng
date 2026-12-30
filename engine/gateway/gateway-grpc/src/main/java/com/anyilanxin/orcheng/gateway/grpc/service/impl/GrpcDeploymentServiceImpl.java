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

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GROUP;

import com.anyilanxin.orcheng.broker.client.business.client.DeploymentClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.deployment.request.DeploymentCreateRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.deployment.request.DeploymentDeleteRequest;
import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.engine.query.EngineQueryClient;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListQueryVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListVo;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationMetadataContext;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.LanguageContext;
import com.anyilanxin.orcheng.gateway.grpc.TenantAuthorizationGuard;
import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DecisionRequirementDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentDecisionDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentProcessDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.LanguageType;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;

/**
 * 部署 gRPC 服务实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class GrpcDeploymentServiceImpl extends DeploymentServiceGrpc.DeploymentServiceImplBase
    implements GrpcService {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_GRPC;
  private final DeploymentClient commands;
  private final GrpcErrorHandle handle;
  private final AtomixCluster atomixCluster;
  private final ClusterTopologyService topologyManager;

  public GrpcDeploymentServiceImpl(
      final DeploymentClient commands,
      final GrpcErrorHandle handle,
      final AtomixCluster atomixCluster,
      final ClusterTopologyService topologyManager) {
    this.commands = commands;
    this.handle = handle;
    this.atomixCluster = atomixCluster;
    this.topologyManager = topologyManager;
  }

  @Override
  public String getServiceName() {
    return "Deployment Service";
  }

  @Override
  public void deployResource(
      final DeploymentServiceOuterClass.DeployResourceRequest request,
      final StreamObserver<DeploymentServiceOuterClass.DeployResourceResponse> responseObserver) {
    final DeploymentCreateRequest brokerRequest = new DeploymentCreateRequest();
    if (!request.getTenantId().isBlank()) {
      brokerRequest.setTenantId(request.getTenantId());
    }
    request
        .getResourcesList()
        .forEach(v -> {
          if (v.getExtendedDataMap().isEmpty()) {
            brokerRequest.addResource(v.getName(), v.getContent().toByteArray());
          } else {
            brokerRequest.addResource(
                v.getName(), v.getContent().toByteArray(), v.getExtendedDataMap());
          }
        });
    commands
        .deployResource(brokerRequest)
        .whenComplete((brokerResponse, throwable) -> {
          if (throwable != null) {
            responseObserver.onError(handle.error(responseObserver, throwable));
          } else {
            if (brokerResponse.isSuccess()) {
              try {
                final DeploymentCreateResponseRecord responseRecord = brokerResponse.getValue();
                try {
                  final DeploymentServiceOuterClass.DeployResourceResponse.Builder builder =
                      DeploymentServiceOuterClass.DeployResourceResponse.newBuilder();
                  builder
                      .setDeploymentId(responseRecord.getDeploymentId())
                      .setTenantId(responseRecord.getTenantId());
                  for (final DeploymentProcessDefinitionResponseRecordValue processDefinitionValue :
                      responseRecord.getProcessDefinitions()) {
                    final DeploymentServiceOuterClass.ProcessDefinition processDefinition =
                        DeploymentServiceOuterClass.ProcessDefinition.newBuilder()
                            .setProcessDefinitionId(processDefinitionValue.getProcessDefinitionId())
                            .setProcessDefinitionKey(
                                processDefinitionValue.getProcessDefinitionKey())
                            .setProcessDefinitionVersion(
                                processDefinitionValue.getProcessDefinitionVersion())
                            .setResourceName(processDefinitionValue.getResourceDefinitionName())
                            .setTenantId(responseRecord.getTenantId())
                            .build();
                    builder.addProcessDefinitions(processDefinition);
                  }
                  for (final DeploymentDecisionDefinitionResponseRecordValue decisionValue :
                      responseRecord.getDecisionDefinitions()) {
                    builder.addDecisionDefinitions(
                        DeploymentServiceOuterClass.DecisionDefinition.newBuilder()
                            .setDecisionDefinitionId(decisionValue.getDecisionDefinitionId())
                            .setDecisionDefinitionKey(decisionValue.getDecisionDefinitionKey())
                            .setDecisionDefinitionName(decisionValue.getDecisionDefinitionName())
                            .setDecisionDefinitionVersion(
                                decisionValue.getDecisionDefinitionVersion())
                            .setDecisionRequirementDefinitionId(
                                decisionValue.getDecisionRequirementDefinitionId())
                            .setDecisionRequirementDefinitionKey(
                                decisionValue.getDecisionRequirementDefinitionKey())
                            .setVersionTag(decisionValue.getVersionTag())
                            .setHistoryTimeToLive(decisionValue.getHistoryTimeToLive())
                            .setResourceName(decisionValue.getResourceDefinitionName())
                            .setTenantId(responseRecord.getTenantId())
                            .build());
                  }
                  for (final DecisionRequirementDefinitionResponseRecordValue drdValue :
                      responseRecord.getDecisionRequirementDefinitions()) {
                    builder.addDecisionRequirementDefinitions(
                        DeploymentServiceOuterClass.DecisionRequirementDefinition.newBuilder()
                            .setDecisionRequirementDefinitionId(
                                drdValue.getDecisionRequirementDefinitionId())
                            .setDecisionRequirementDefinitionKey(
                                drdValue.getDecisionRequirementDefinitionKey())
                            .setDecisionRequirementDefinitionName(
                                drdValue.getDecisionRequirementDefinitionName())
                            .setDecisionRequirementsVersion(
                                drdValue.getDecisionRequirementsVersion())
                            .setResourceName(drdValue.getResourceDefinitionName())
                            .setTenantId(responseRecord.getTenantId())
                            .build());
                  }
                  responseObserver.onNext(builder.build());
                  responseObserver.onCompleted();
                } finally {
                  responseRecord.reset();
                }
              } catch (final Exception e) {
                LOG.error("Failed to build deployment response", e);
                responseObserver.onError(handle.error(responseObserver, e));
              }
            } else {
              responseObserver.onError(handle.error(responseObserver, brokerResponse));
            }
          }
        });
  }

  @Override
  public void deleteResource(
      final DeploymentServiceOuterClass.DeleteResourceRequest request,
      final StreamObserver<DeploymentServiceOuterClass.DeleteResourceResponse> responseObserver) {
    final DeploymentDeleteRequest brokerRequest =
        new DeploymentDeleteRequest().setDeploymentId(request.getResourceKey());
    commands
        .deleteResource(brokerRequest)
        .whenComplete((brokerResponse, throwable) -> {
          if (throwable != null) {
            responseObserver.onError(handle.error(responseObserver, throwable));
          } else {
            if (brokerResponse.isSuccess()) {
              final DeploymentServiceOuterClass.DeleteResourceResponse deleteResourceResponse =
                  DeploymentServiceOuterClass.DeleteResourceResponse.newBuilder().build();
              responseObserver.onNext(deleteResourceResponse);
              responseObserver.onCompleted();
            } else {
              responseObserver.onError(handle.error(responseObserver, brokerResponse));
            }
          }
        });
  }

  @Override
  public void listTemplates(
      final DeploymentServiceOuterClass.ListTemplatesRequest request,
      final StreamObserver<DeploymentServiceOuterClass.ListTemplatesResponse> responseObserver) {
    try {
      final String effectiveTenantId;
      try {
        effectiveTenantId =
            TenantAuthorizationGuard.resolveSingleTenant(
                AuthorizationMetadataContext.authorizationMetadata(),
                request.getTenantId(),
                "模板列表");
      } catch (final TenantAuthorizationGuard.TenantAccessDeniedException e) {
        throw Status.PERMISSION_DENIED.withDescription(e.getMessage()).asRuntimeException();
      }
      final EngineQueryClient client = queryClient();
      final int partitionId = client.randomPartition();
      final TemplateListVo page =
          client.query(
              QueryTypes.TEMPLATE_LIST,
              partitionId,
              new TemplateListQueryVo(
                  partitionId,
                  effectiveTenantId == null || effectiveTenantId.isEmpty()
                      ? null
                      : effectiveTenantId,
                  request.getAfterResourceDefinitionId(),
                  request.getLimit()),
              TemplateListVo.class);
      final var builder = DeploymentServiceOuterClass.ListTemplatesResponse.newBuilder();
      for (final TemplateListVo.Row row : page.rows()) {
        builder.addTemplates(
            DeploymentServiceOuterClass.DeployedTemplate.newBuilder()
                .setResourceDefinitionId(row.resourceDefinitionId())
                .setDeploymentId(row.deploymentId())
                .setResourceName(row.resourceName())
                .setVersion(row.version())
                .setTenantId(row.tenantId() == null ? "" : row.tenantId())
                .setContent(row.content())
                .putAllExtendedData(row.extendedData())
                .build());
      }
      if (page.nextCursor() != null) {
        builder.setNextCursor(page.nextCursor());
      }
      responseObserver.onNext(builder.build());
      responseObserver.onCompleted();
    } catch (final Exception e) {
      responseObserver.onError(handle.error(responseObserver, e));
    }
  }

  /** 按当前调用构造查询客户端：活分区快照 + 当前请求语言（与密钥查询同构，随机路由分摊读负载）。 */
  private EngineQueryClient queryClient() {
    final var ids = topologyManager.getActivityPartitionIds();
    final List<Integer> partitions = new ArrayList<>(ids.size());
    if (ids.isEmpty()) {
      throw new IllegalStateException("集群暂无活分区，无法路由模版查询");
    }
    ids.forEachInt(partitions::add);
    final LanguageType language = LanguageContext.current();
    return new EngineQueryClient(
        atomixCluster,
        partitionId ->
            topologyManager.getPartitionLeader(PartitionId.from(BUSINESS_RAFT_GROUP, partitionId)),
        partitions,
        language == LanguageType.UNSET ? null : language.tag());
  }
}
