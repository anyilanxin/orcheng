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

import com.anyilanxin.orcheng.broker.client.business.client.JobClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.job.request.JobCompleteRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.job.request.JobFailRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.job.request.JobThrowErrorRequest;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationMetadataContext;
import com.anyilanxin.orcheng.gateway.grpc.GrpcErrorHandle;
import com.anyilanxin.orcheng.gateway.grpc.TenantAuthorizationGuard;
import com.anyilanxin.orcheng.gateway.grpc.service.GrpcService;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass;
import com.anyilanxin.orcheng.gateway.job.GatewayJobHub;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;

/**
 * JobService gRPC 服务：业务命令面（complete/fail/retries/timeout/throwError）经标准命令通道（commandapi）进
 * raft；消费面为流推送（OpenJobStream，注册即订阅快照）与长轮询（PullJobs，经标准激活命令全分区探测）。 完成无需独立通道——client 直接调 CompleteJob。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class GrpcJobServiceImpl extends JobServiceGrpc.JobServiceImplBase implements GrpcService {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_GRPC;

  private final JobClient commands;
  private final GrpcErrorHandle handle;
  private final GatewayJobHub jobHub;

  public GrpcJobServiceImpl(
      final JobClient commands, final GrpcErrorHandle handle, final GatewayJobHub jobHub) {
    this.commands = commands;
    this.handle = handle;
    this.jobHub = jobHub;
  }

  @Override
  public String getServiceName() {
    return "Job Service";
  }

  // —— 业务命令面 ——

  @Override
  public void updateJobRetries(
      final JobServiceOuterClass.UpdateJobRetriesRequest request,
      final StreamObserver<JobServiceOuterClass.UpdateJobRetriesResponse> responseObserver) {
    super.updateJobRetries(request, responseObserver);
  }

  @Override
  public void throwError(
      final JobServiceOuterClass.ThrowErrorRequest request,
      final StreamObserver<JobServiceOuterClass.ThrowErrorResponse> responseObserver) {
    final JobThrowErrorRequest brokerRequest =
        new JobThrowErrorRequest(request.getJobKey(), request.getErrorCode())
            .setErrorMessage(request.getErrorMessage())
            .setVariables(ensureJsonSet(request.getVariables()));
    commands
        .throwError(brokerRequest)
        .whenComplete((brokerResponse, throwable) -> {
          if (throwable != null) {
            responseObserver.onError(handle.error(responseObserver, throwable));
          } else {
            if (brokerResponse.isSuccess()) {
              responseObserver.onNext(JobServiceOuterClass.ThrowErrorResponse.newBuilder().build());
              responseObserver.onCompleted();
            } else {
              responseObserver.onError(handle.error(responseObserver, brokerResponse));
            }
          }
        });
  }

  @Override
  public void failJob(
      final JobServiceOuterClass.FailJobRequest request,
      final StreamObserver<JobServiceOuterClass.FailJobResponse> responseObserver) {
    final long retryBackOff = request.getRetryBackOff();
    if (retryBackOff < 0 || retryBackOff > Integer.MAX_VALUE) {
      // proto 为 int64，裸截断会把大值静默变成负数写入重试调度，越界直接拒绝
      responseObserver.onError(
          handle.error(
              responseObserver,
              new IllegalArgumentException(
                  "retryBackOff out of range [0, " + Integer.MAX_VALUE + "]: " + retryBackOff)));
      return;
    }
    final JobFailRequest brokerRequest =
        new JobFailRequest(request.getJobKey(), request.getRetries(), (int) retryBackOff)
            .setErrorMessage(request.getErrorMessage());
    commands
        .failJob(brokerRequest)
        .whenComplete((brokerResponse, throwable) -> {
          if (throwable != null) {
            responseObserver.onError(handle.error(responseObserver, throwable));
          } else {
            if (brokerResponse.isSuccess()) {
              final JobServiceOuterClass.FailJobResponse response =
                  JobServiceOuterClass.FailJobResponse.newBuilder().build();
              responseObserver.onNext(response);
              responseObserver.onCompleted();
            } else {
              responseObserver.onError(handle.error(responseObserver, brokerResponse));
            }
          }
        });
  }

  @Override
  public void completeJob(
      final JobServiceOuterClass.CompleteJobRequest request,
      final StreamObserver<JobServiceOuterClass.CompleteJobResponse> responseObserver) {
    final JobCompleteRequest brokerRequest =
        new JobCompleteRequest(request.getJobKey())
            .setVariables(ensureJsonSet(request.getVariables()))
            .setLocalVariables(ensureJsonSet(request.getLocalVariables()));
    commands
        .completeJob(brokerRequest)
        .whenComplete((brokerResponse, throwable) -> {
          if (throwable != null) {
            responseObserver.onError(handle.error(responseObserver, throwable));
          } else {
            if (brokerResponse.isSuccess()) {
              final JobServiceOuterClass.CompleteJobResponse response =
                  JobServiceOuterClass.CompleteJobResponse.newBuilder().build();
              responseObserver.onNext(response);
              responseObserver.onCompleted();
            } else {
              responseObserver.onError(handle.error(responseObserver, brokerResponse));
            }
          }
        });
  }

  // —— 消费面（流推送 + 长轮询；完成走 CompleteJob 命令 rpc） ——

  @Override
  public StreamObserver<JobServiceOuterClass.OpenStreamRequest> openJobStream(
      final StreamObserver<JobServiceOuterClass.JobDelivery> responseObserver) {
    // 在建流当下捕获调用方授权元数据（onNext 异步回调期间保留同一身份上下文）
    final Map<String, Object> callerMetadata = AuthorizationMetadataContext.authorizationMetadata();
    // 三态状态机：-1 未注册 / -2 已取消 / >0 已注册 streamId
    final AtomicLong streamId = new AtomicLong(-1);
    final ServerCallStreamObserver<JobServiceOuterClass.JobDelivery> serverObserver =
        responseObserver
                instanceof final ServerCallStreamObserver<JobServiceOuterClass.JobDelivery> s
            ? s
            : null;
    final Runnable deregisterOnCancel =
        () -> {
          final long id = streamId.getAndSet(-2);
          if (id > 0) {
            jobHub.deregisterStream(id, "cancelled");
          }
        };
    if (serverObserver != null) {
      serverObserver.setOnCancelHandler(deregisterOnCancel);
    }
    return new StreamObserver<>() {

      @Override
      public void onNext(final JobServiceOuterClass.OpenStreamRequest message) {
        switch (message.getKindCase()) {
          case REGISTER -> {
            final long current = streamId.get();
            if (current == -2 || (serverObserver != null && serverObserver.isCancelled())) {
              return;
            }
            if (current > 0) {
              LOG.warn("Duplicate stream register ignored [stream: {}]", current);
              return;
            }
            if (message.getRegister().getType().isBlank()) {
              responseObserver.onError(
                  Status.INVALID_ARGUMENT.withDescription("job 流注册必须携带非空 type").asException());
              return;
            }
            if (message.getRegister().getTimeout() < 1) {
              // 超时是推送路径的激活租期来源，缺省即无界租期（丢失推送永不回收），注册即拒
              responseObserver.onError(
                  Status.INVALID_ARGUMENT
                      .withDescription("job 流注册必须携带处理超时 timeout(ms)")
                      .asException());
              return;
            }
            final List<String> effectiveTenants;
            try {
              effectiveTenants =
                  TenantAuthorizationGuard.resolveTenants(
                      callerMetadata, message.getRegister().getTenantIdsList(), "任务流");
            } catch (final TenantAuthorizationGuard.TenantAccessDeniedException e) {
              responseObserver.onError(
                  Status.PERMISSION_DENIED.withDescription(e.getMessage()).asException());
              return;
            }
            final long id =
                jobHub.registerStream(
                    message.getRegister().getType(),
                    message.getRegister().getWorker(),
                    message.getRegister().getCapacity(),
                    message.getRegister().getTimeout(),
                    effectiveTenants,
                    message.getRegister().getFetchVariablesList(),
                    responseObserver);
            if (id < 0) {
              responseObserver.onError(
                  Status.UNAVAILABLE.withDescription("Gateway is shutting down").asException());
              return;
            }
            if (!streamId.compareAndSet(-1, id)) {
              // 注册期间被并发取消或重复注册，立即注销避免泄漏
              jobHub.deregisterStream(id, "cancelled-during-register");
            }
          }
          default -> LOG.debug("OpenJobStream request without kind ignored");
        }
      }

      @Override
      public void onError(final Throwable t) {
        final long id = streamId.getAndSet(-2);
        if (id > 0) {
          jobHub.deregisterStream(id, "error: " + t.getMessage());
        }
      }

      @Override
      public void onCompleted() {
        final long id = streamId.getAndSet(-2);
        if (id > 0) {
          jobHub.completeStream(id, "completed");
        } else {
          responseObserver.onCompleted();
        }
      }
    };
  }

  @Override
  public void pullJobs(
      final JobServiceOuterClass.PullRequest request,
      final StreamObserver<JobServiceOuterClass.PullResponse> responseObserver) {
    final Map<String, Object> callerMetadata = AuthorizationMetadataContext.authorizationMetadata();
    final List<String> effectiveTenants;
    try {
      effectiveTenants =
          TenantAuthorizationGuard.resolveTenants(
              callerMetadata, request.getTenantIdsList(), "任务拉取");
    } catch (final TenantAuthorizationGuard.TenantAccessDeniedException e) {
      responseObserver.onError(
          Status.PERMISSION_DENIED.withDescription(e.getMessage()).asException());
      return;
    }
    final JobServiceOuterClass.PullRequest effectiveRequest =
        JobServiceOuterClass.PullRequest.newBuilder(request)
            .clearTenantIds()
            .addAllTenantIds(effectiveTenants)
            .build();
    final DirectBuffer authBuffer = AuthorizationMetadataContext.encodeMetadata(callerMetadata);
    final Runnable cancelPull = jobHub.pullJobs(effectiveRequest, responseObserver, authBuffer);
    if (responseObserver
        instanceof
        final ServerCallStreamObserver<JobServiceOuterClass.PullResponse> serverObserver) {
      // 客户端断开立即释放挂起槽位，不留等窗口超时
      serverObserver.setOnCancelHandler(cancelPull);
    }
  }
}
