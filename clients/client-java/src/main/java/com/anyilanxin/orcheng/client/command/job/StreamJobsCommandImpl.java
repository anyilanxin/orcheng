/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.client.command.job;

import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.JsonMapper;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.OrchengStreamingClientFutureImpl;
import com.anyilanxin.orcheng.client.command.job.worker.ActivatedJobImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass;
import com.google.protobuf.GeneratedMessage;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * 实时流订阅命令实现（workjob 设计 §8.1）：OpenJobStream 双向流，注册即开流。
 *
 * <p>重连与退避统一由 {@link com.anyilanxin.orcheng.client.command.job.worker.JobStreamerImpl} 接管， 本命令不再嵌套
 * {@code RetriableStreamingFutureImpl}；支持手动流控（{@code request(1)}）以避免 gRPC 回调线程阻塞。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class StreamJobsCommandImpl
    implements StreamJobsCommandStep1,
        StreamJobsCommandStep1.StreamJobsCommandStep2,
        StreamJobsCommandStep1.StreamJobsCommandStep3 {

  private final JobServiceGrpc.JobServiceStub asyncStub;
  private final JsonMapper jsonMapper;
  private final OrchengClientConfiguration config;

  private final JobServiceOuterClass.StreamRegister.Builder builder;
  private final Set<String> defaultTenantIds;
  private final Set<String> customTenantIds;

  private Consumer<ActivatedJob> consumer;
  private BiConsumer<ActivatedJob, Runnable> consumerWithRelease;
  private int manualFlowControlPermits;
  private Duration requestTimeout;

  public StreamJobsCommandImpl(
      final JobServiceGrpc.JobServiceStub asyncStub,
      final JsonMapper jsonMapper,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final OrchengClientConfiguration config) {
    this.asyncStub = Objects.requireNonNull(asyncStub);
    this.jsonMapper = Objects.requireNonNull(jsonMapper);
    Objects.requireNonNull(retryPredicate);
    this.config = Objects.requireNonNull(config);

    builder = JobServiceOuterClass.StreamRegister.newBuilder();
    timeout(config.getDefaultJobTimeout());
    workerName(config.getDefaultJobWorkerName());
    defaultTenantIds = new HashSet<>(config.getDefaultJobWorkerTenantIds());
    customTenantIds = new HashSet<>();
  }

  /**
   * 启用 gRPC 手动流控（供 worker 使用）：初始放行 {@code initialPermits} 条，每条任务处理结束后通过回调归还 1 额度， 避免满额时在 gRPC
   * 回调线程内阻塞等待。
   */
  public StreamJobsCommandImpl manualFlowControl(
      final int initialPermits, final BiConsumer<ActivatedJob, Runnable> consumerWithRelease) {
    this.manualFlowControlPermits = Math.max(1, initialPermits);
    this.consumerWithRelease = Objects.requireNonNull(consumerWithRelease);
    return this;
  }

  @Override
  public FinalCommandStep<StreamJobsResponse> requestTimeout(final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<StreamJobsResponse> send() {
    final var effectiveTenantIds = customTenantIds.isEmpty() ? defaultTenantIds : customTenantIds;
    builder.clearTenantIds().addAllTenantIds(effectiveTenantIds);
    final JobServiceOuterClass.StreamRegister register = builder.build();
    final int permits = manualFlowControlPermits;
    final BiConsumer<ActivatedJob, Runnable> ackConsumer = consumerWithRelease;
    final Consumer<ActivatedJob> plainConsumer = consumer;

    final StreamJobsFuture future =
        new StreamJobsFuture(
            new StreamJobsResponseImpl(),
            permits,
            (delivery, release) -> {
              final ActivatedJob job = new ActivatedJobImpl(jsonMapper, delivery);
              if (ackConsumer != null) {
                ackConsumer.accept(job, release);
              } else {
                try {
                  plainConsumer.accept(job);
                } finally {
                  release.run();
                }
              }
            });
    final StreamObserver<JobServiceOuterClass.OpenStreamRequest> requestObserver =
        asyncStub.openJobStream(future);
    future.bindRequestObserver(requestObserver);
    requestObserver.onNext(
        JobServiceOuterClass.OpenStreamRequest.newBuilder().setRegister(register).build());
    return future;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep2 jobType(final String jobType) {
    builder.setType(Objects.requireNonNull(jobType, "必须指定 job 类型"));
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 consumer(
      final Consumer<ActivatedJob> consumer) {
    this.consumer = Objects.requireNonNull(consumer, "必须指定 job 消费者");
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 timeout(final Duration timeout) {
    Objects.requireNonNull(timeout, "必须指定 job 超时");
    builder.setTimeout(timeout.toMillis());
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 workerName(final String workerName) {
    builder.setWorker(workerName);
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 fetchVariables(
      final List<String> fetchVariables) {
    builder.clearFetchVariables().addAllFetchVariables(fetchVariables);
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 fetchVariables(
      final String... fetchVariables) {
    return fetchVariables(Arrays.asList(fetchVariables));
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 tenantId(final String tenantId) {
    customTenantIds.add(tenantId);
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 tenantIds(final List<String> tenantIds) {
    customTenantIds.clear();
    customTenantIds.addAll(tenantIds);
    return this;
  }

  @Override
  public StreamJobsCommandStep1.StreamJobsCommandStep3 tenantIds(final String... tenantIds) {
    return tenantIds(Arrays.asList(tenantIds));
  }

  private static final class StreamJobsFuture
      extends OrchengStreamingClientFutureImpl<
          StreamJobsResponse, JobServiceOuterClass.JobDelivery> {
    private final int manualPermits;
    private final BiConsumer<JobServiceOuterClass.JobDelivery, Runnable> handler;
    private final Object requestLock = new Object();
    private volatile StreamObserver<JobServiceOuterClass.OpenStreamRequest> requestObserver;
    private volatile ClientCallStreamObserver<GeneratedMessage> callObserver;
    private volatile boolean terminated;

    private StreamJobsFuture(
        final StreamJobsResponse response,
        final int manualPermits,
        final BiConsumer<JobServiceOuterClass.JobDelivery, Runnable> handler) {
      super(response, delivery -> {});
      this.manualPermits = manualPermits;
      this.handler = handler;
    }

    private void bindRequestObserver(
        final StreamObserver<JobServiceOuterClass.OpenStreamRequest> observer) {
      requestObserver = observer;
    }

    @Override
    public void beforeStart(final ClientCallStreamObserver<GeneratedMessage> requestStream) {
      callObserver = requestStream;
      if (manualPermits > 0) {
        requestStream.disableAutoRequestWithInitial(manualPermits);
      }
      super.beforeStart(requestStream);
    }

    @Override
    public void onNext(final JobServiceOuterClass.JobDelivery delivery) {
      final Runnable release = new ReleaseOnce();
      try {
        handler.accept(delivery, release);
      } catch (final Exception e) {
        release.run();
        terminated = true;
        completeExceptionally(e);
        throw e;
      }
    }

    @Override
    public void onError(final Throwable throwable) {
      terminated = true;
      super.onError(throwable);
    }

    @Override
    public void onCompleted() {
      terminated = true;
      super.onCompleted();
    }

    @Override
    public boolean cancel(final boolean mayInterruptIfRunning, final Throwable cause) {
      terminated = true;
      if (cause == null && requestObserver != null) {
        try {
          requestObserver.onCompleted();
        } catch (final Exception ignored) {
          // 通道可能已被服务端关闭，交由下方 cancel 兜底释放
        }
      }
      return super.cancel(mayInterruptIfRunning, cause);
    }

    private final class ReleaseOnce implements Runnable {
      private final AtomicBoolean released = new AtomicBoolean(false);

      @Override
      public void run() {
        if (manualPermits <= 0 || terminated || !released.compareAndSet(false, true)) {
          return;
        }
        final ClientCallStreamObserver<GeneratedMessage> call = callObserver;
        if (call != null) {
          synchronized (requestLock) {
            if (!terminated) {
              call.request(1);
            }
          }
        }
      }
    }
  }
}
