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

import com.anyilanxin.orcheng.broker.client.business.client.SecretClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeleteRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeployRequest;
import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.engine.query.EngineQueryClient;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.engine.query.business.secret.SecretGetQueryVo;
import com.anyilanxin.orcheng.engine.query.business.secret.SecretGetVo;
import com.anyilanxin.orcheng.engine.query.business.secret.SecretListQueryVo;
import com.anyilanxin.orcheng.engine.query.business.secret.SecretListVo;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationMetadataContext;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.LanguageContext;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceOuterClass;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployResponseRecord;
import com.anyilanxin.orcheng.protocol.common.LanguageType;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UserMetadataConstant;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;

/**
 * 密钥 gRPC 服务实现。
 *
 * <p>写（部署/删除）经命令面客户端钉 DISTRIBUTE_PARTITION（单写入口）；读（取值/列表）经引擎查询通道随机路由活分区——密钥行经分发 全分区可得。取值/列表在 gRPC
 * 工作线程内同步完成（查询通道 10s 超时上界，上游 runtime 带 TTL 缓存，量级可控）。
 *
 * <p>列表契约：只回名字与元数据，密钥值不出列表端点（值在仓储层投影即被截断）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class GrpcSecretServiceImpl extends SecretServiceGrpc.SecretServiceImplBase
    implements GrpcService {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_GRPC;
  private final SecretClient commands;
  private final GrpcErrorHandle handle;
  private final AtomixCluster atomixCluster;
  private final ClusterTopologyService topologyManager;

  public GrpcSecretServiceImpl(
      final SecretClient commands,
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
    return "Secret Service";
  }

  @Override
  public void deploySecret(
      final SecretServiceOuterClass.DeploySecretRequest request,
      final StreamObserver<SecretServiceOuterClass.DeploySecretResponse> responseObserver) {
    final SecretDeployRequest brokerRequest =
        new SecretDeployRequest()
            .setSecretName(request.getSecretName())
            .setSecretValue(request.getSecretValue())
            .setTenantId(normalizeTenant(request.getTenantId()));
    commands
        .deploySecret(brokerRequest)
        .whenComplete(
            (brokerResponse, throwable) -> {
              if (throwable != null) {
                responseObserver.onError(handle.error(responseObserver, throwable));
              } else if (brokerResponse.isSuccess()) {
                final SecretDeployResponseRecord responseRecord = brokerResponse.getValue();
                try {
                  responseObserver.onNext(
                      SecretServiceOuterClass.DeploySecretResponse.newBuilder()
                          .setSecretId(responseRecord.getSecretId())
                          .setSecretName(responseRecord.getSecretName())
                          .setSecretVersion(responseRecord.getSecretVersion())
                          .build());
                  responseObserver.onCompleted();
                } catch (final Exception e) {
                  LOG.error("Failed to build secret deploy response", e);
                  responseObserver.onError(handle.error(responseObserver, e));
                } finally {
                  responseRecord.reset();
                }
              } else {
                responseObserver.onError(handle.error(responseObserver, brokerResponse));
              }
            });
  }

  @Override
  public void deleteSecret(
      final SecretServiceOuterClass.DeleteSecretRequest request,
      final StreamObserver<SecretServiceOuterClass.DeleteSecretResponse> responseObserver) {
    final SecretDeleteRequest brokerRequest =
        new SecretDeleteRequest()
            .setSecretName(request.getSecretName())
            .setTenantId(normalizeTenant(request.getTenantId()));
    commands
        .deleteSecret(brokerRequest)
        .whenComplete(
            (brokerResponse, throwable) -> {
              if (throwable != null) {
                responseObserver.onError(handle.error(responseObserver, throwable));
              } else if (brokerResponse.isSuccess()) {
                responseObserver.onNext(
                    SecretServiceOuterClass.DeleteSecretResponse.newBuilder().build());
                responseObserver.onCompleted();
              } else {
                responseObserver.onError(handle.error(responseObserver, brokerResponse));
              }
            });
  }

  @Override
  public void getSecret(
      final SecretServiceOuterClass.GetSecretRequest request,
      final StreamObserver<SecretServiceOuterClass.GetSecretResponse> responseObserver) {
    try {
      final String tenantId = normalizeTenant(request.getTenantId());
      checkSecretReadAccess(tenantId);
      final EngineQueryClient client = queryClient();
      final int partitionId = client.randomPartition();
      final SecretGetVo secret =
          client.query(
              QueryTypes.SECRET_GET,
              partitionId,
              new SecretGetQueryVo(partitionId, tenantId, request.getSecretName()),
              SecretGetVo.class);
      responseObserver.onNext(
          SecretServiceOuterClass.GetSecretResponse.newBuilder()
              .setFound(secret.found())
              .setSecretValue(secret.secretValue())
              .setSecretVersion(secret.secretVersion())
              .build());
      responseObserver.onCompleted();
    } catch (final Exception e) {
      responseObserver.onError(handle.error(responseObserver, e));
    }
  }

  @Override
  public void listSecrets(
      final SecretServiceOuterClass.ListSecretsRequest request,
      final StreamObserver<SecretServiceOuterClass.ListSecretsResponse> responseObserver) {
    try {
      final String tenantId = normalizeTenant(request.getTenantId());
      checkSecretReadAccess(tenantId);
      final EngineQueryClient client = queryClient();
      final int partitionId = client.randomPartition();
      final SecretListVo page =
          client.query(
              QueryTypes.SECRET_LIST,
              partitionId,
              new SecretListQueryVo(
                  partitionId,
                  tenantId,
                  request.getAfterSecretName().isEmpty() ? null : request.getAfterSecretName(),
                  request.getLimit()),
              SecretListVo.class);
      final var builder = SecretServiceOuterClass.ListSecretsResponse.newBuilder();
      for (final SecretListVo.Row row : page.rows()) {
        builder.addSecrets(
            SecretServiceOuterClass.SecretMetadata.newBuilder()
                .setSecretName(row.secretName())
                .setSecretVersion(row.secretVersion())
                .setUpdateTime(row.updateTime())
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

  private static String normalizeTenant(final String tenantId) {
    return tenantId == null || tenantId.isBlank()
        ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
        : tenantId;
  }

  private static void checkSecretReadAccess(final String requestedTenantId) {
    final Map<String, Object> metadata = AuthorizationMetadataContext.authorizationMetadata();
    if (metadata.isEmpty()) {
      return;
    }
    if (hasAdminGroup(metadata.get(UserMetadataConstant.GROUPS))) {
      return;
    }
    final Object callerTenant = metadata.get(UserMetadataConstant.TENANT_ID);
    if (callerTenant == null
        || !requestedTenantId.equals(normalizeTenant(String.valueOf(callerTenant)))) {
      throw Status.PERMISSION_DENIED
          .withDescription("无权访问目标租户密钥: " + requestedTenantId)
          .asRuntimeException();
    }
  }

  private static boolean hasAdminGroup(final Object groups) {
    if (groups instanceof final Collection<?> list) {
      for (final Object g : list) {
        if (g != null && "admin".equalsIgnoreCase(String.valueOf(g))) {
          return true;
        }
      }
    }
    return false;
  }

  /** 按当前调用构造查询客户端：活分区快照（拓扑扩缩后无需重启即感知）+ 当前请求语言（grpc Context 只在本线程可读）。 */
  private EngineQueryClient queryClient() {
    final var ids = topologyManager.getActivityPartitionIds();
    final List<Integer> partitions = new ArrayList<>(ids.size());
    if (ids.isEmpty()) {
      throw new IllegalStateException("集群暂无活分区，无法路由密钥查询");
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
