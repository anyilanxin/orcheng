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
package com.anyilanxin.orcheng.gateway.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.client.DeploymentClient;
import com.anyilanxin.orcheng.broker.client.business.client.JobClient;
import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.impl.GrpcDeploymentServiceImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.impl.GrpcJobServiceImpl;
import com.anyilanxin.orcheng.gateway.job.GatewayJobHub;
import com.anyilanxin.orcheng.protocol.common.UserMetadataConstant;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import org.agrona.collections.IntHashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * R2-P0-10：验证 gRPC JobService（openJobStream / pullJobs）与 DeploymentService（listTemplates）
 * 的跨租户劫持拦截、省略租户默认收敛到调用方自身租户、以及管理员与未开启鉴权模式的正常放行。
 */
class TenantAuthorizationTest {
  private ScheduledExecutorService scheduler;
  private GatewayJobHub jobHub;
  private GrpcJobServiceImpl jobService;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    jobHub = new GatewayJobHub(scheduler, 100L);
    jobService = new GrpcJobServiceImpl(mock(JobClient.class), new GrpcErrorHandle(), jobHub);
  }

  @AfterEach
  void tearDown() {
    jobHub.close();
    scheduler.shutdownNow();
  }

  @Test
  void openJobStreamRejectsCrossTenantAndDefaultsToCallerTenant() {
    final Map<String, Object> tenantA =
        Map.of(
            UserMetadataConstant.USER_ID, "u1",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("dev"));

    // 跨租户注册 -> PERMISSION_DENIED
    final AtomicReference<Throwable> deniedErr = new AtomicReference<>();
    Context.current()
        .withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, tenantA)
        .run(
            () -> {
              final var reqObserver = jobService.openJobStream(recordingObserver(deniedErr));
              reqObserver.onNext(
                  JobServiceOuterClass.OpenStreamRequest.newBuilder()
                      .setRegister(
                          JobServiceOuterClass.StreamRegister.newBuilder()
                              .setType("payment")
                              .setWorker("w1")
                              .setTimeout(5_000)
                              .addTenantIds("tenant-b")
                              .build())
                      .build());
            });
    assertThat(deniedErr.get()).isInstanceOf(StatusException.class);
    assertThat(((StatusException) deniedErr.get()).getStatus().getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    assertThat(jobHub.streamCount()).isZero();

    // 省略租户 -> 自动收敛到调用方自身租户 tenant-a
    final AtomicReference<Throwable> okErr = new AtomicReference<>();
    Context.current()
        .withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, tenantA)
        .run(
            () -> {
              final var reqObserver = jobService.openJobStream(recordingObserver(okErr));
              reqObserver.onNext(
                  JobServiceOuterClass.OpenStreamRequest.newBuilder()
                      .setRegister(
                          JobServiceOuterClass.StreamRegister.newBuilder()
                              .setType("payment")
                              .setWorker("w1")
                              .setTimeout(5_000)
                              .build())
                      .build());
            });
    assertThat(okErr.get()).isNull();
    assertThat(jobHub.streamCount()).isEqualTo(1);
    assertThat(jobHub.describe().getFirst().tenantIds()).containsExactly("tenant-a");
  }

  @Test
  void openJobStreamAllowsAdminAndUnauthenticatedModes() {
    final Map<String, Object> admin =
        Map.of(
            UserMetadataConstant.USER_ID, "root",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("admin"));

    // 管理员允许订阅异租户
    final AtomicReference<Throwable> adminErr = new AtomicReference<>();
    Context.current()
        .withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, admin)
        .run(
            () -> {
              final var reqObserver = jobService.openJobStream(recordingObserver(adminErr));
              reqObserver.onNext(
                  JobServiceOuterClass.OpenStreamRequest.newBuilder()
                      .setRegister(
                          JobServiceOuterClass.StreamRegister.newBuilder()
                              .setType("payment")
                              .setWorker("w-admin")
                              .setTimeout(5_000)
                              .addTenantIds("tenant-b")
                              .build())
                      .build());
            });
    assertThat(adminErr.get()).isNull();
    assertThat(jobHub.streamCount()).isEqualTo(1);

    // 未开启鉴权（无 metadata）-> 原样放行
    final AtomicReference<Throwable> unauthErr = new AtomicReference<>();
    final var reqObserver = jobService.openJobStream(recordingObserver(unauthErr));
    reqObserver.onNext(
        JobServiceOuterClass.OpenStreamRequest.newBuilder()
            .setRegister(
                JobServiceOuterClass.StreamRegister.newBuilder()
                    .setType("payment")
                    .setWorker("w-unauth")
                    .setTimeout(5_000)
                    .addTenantIds("tenant-c")
                    .build())
            .build());
    assertThat(unauthErr.get()).isNull();
    assertThat(jobHub.streamCount()).isEqualTo(2);
  }

  @Test
  void pullJobsRejectsCrossTenantWithPermissionDenied() {
    final Map<String, Object> tenantA =
        Map.of(
            UserMetadataConstant.USER_ID, "u1",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("dev"));
    final AtomicReference<Throwable> err = new AtomicReference<>();

    Context.current()
        .withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, tenantA)
        .run(
            () ->
                jobService.pullJobs(
                    JobServiceOuterClass.PullRequest.newBuilder()
                        .setType("payment")
                        .setMaxBatch(5)
                        .setDeadlineMs(50)
                        .setLockTimeoutMs(5_000)
                        .addTenantIds("tenant-b")
                        .build(),
                    recordingObserver(err)));

    assertThat(err.get()).isInstanceOf(StatusException.class);
    assertThat(((StatusException) err.get()).getStatus().getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    assertThat(jobHub.pendingPullCount()).isZero();
  }

  @Test
  void listTemplatesRejectsCrossTenantBeforeQueryingPartitions() {
    final ClusterTopologyService topology = mock(ClusterTopologyService.class);
    when(topology.getActivityPartitionIds()).thenReturn(new IntHashSet());
    final GrpcDeploymentServiceImpl deploymentService =
        new GrpcDeploymentServiceImpl(
            mock(DeploymentClient.class),
            new GrpcErrorHandle(),
            mock(AtomixCluster.class),
            topology);

    final Map<String, Object> tenantA =
        Map.of(
            UserMetadataConstant.USER_ID, "u1",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("dev"));
    final AtomicReference<Throwable> err = new AtomicReference<>();

    Context.current()
        .withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, tenantA)
        .run(
            () ->
                deploymentService.listTemplates(
                    DeploymentServiceOuterClass.ListTemplatesRequest.newBuilder()
                        .setTenantId("tenant-b")
                        .setLimit(10)
                        .build(),
                    recordingObserver(err)));

    assertThat(err.get()).isInstanceOf(StatusRuntimeException.class);
    assertThat(((StatusRuntimeException) err.get()).getStatus().getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    verify(topology, never()).getActivityPartitionIds();
  }

  private static <T> StreamObserver<T> recordingObserver(final AtomicReference<Throwable> error) {
    return new StreamObserver<>() {
      @Override
      public void onNext(final T value) {}

      @Override
      public void onError(final Throwable t) {
        error.set(t);
      }

      @Override
      public void onCompleted() {}
    };
  }
}
