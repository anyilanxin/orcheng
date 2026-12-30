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
package com.anyilanxin.orcheng.gateway.job;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.client.business.commandapi.job.request.JobBatchActivateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.StreamPush;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.BrokerClusterState;
import com.anyilanxin.orcheng.cluster.config.BrokerTopologyManager;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.JobDelivery;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.PullRequest;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.PullResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.activate.JobBatchActivateResponseRecord;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** {@link GatewayJobHub} 与 {@link DeliveryStream} 加固回归测试。 */
class GatewayJobHubHardeningTest {
  private ScheduledExecutorService scheduler;
  private GatewayJobHub hub;
  private BrokerClient brokerClient;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    hub = new GatewayJobHub(scheduler, 5_000);
    brokerClient = mock(BrokerClient.class);
    final BrokerTopologyManager topologyManager = mock(BrokerTopologyManager.class);
    final BrokerClusterState topology = mock(BrokerClusterState.class);
    when(brokerClient.getTopologyManager()).thenReturn(topologyManager);
    when(topologyManager.getTopology()).thenReturn(topology);
    when(topology.getActivePartitions())
        .thenReturn(
            Set.of(
                PartitionId.from("business", 1),
                PartitionId.from("business", 2),
                PartitionId.from("business", 3)));
    hub.setBrokerClient(brokerClient);
  }

  @AfterEach
  void tearDown() {
    scheduler.shutdownNow();
  }

  @Test
  void pullRejectsNonPositiveLockTimeout() {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final PullRequest req = PullRequest.newBuilder().setType("t").setMaxBatch(1).setDeadlineMs(500).build();
    hub.pullJobs(req, observer(r -> {}, error::set, () -> {}));
    assertThat(error.get()).isInstanceOf(StatusException.class);
    assertThat(((StatusException) error.get()).getStatus().getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void pullProbesSequentiallyAndExpandsDefaultTenantAndStopsAfterFirstHit() throws Exception {
    final List<JobBatchActivateRequest> sent = new CopyOnWriteArrayList<>();
    when(brokerClient.sendRequest(any(JobBatchActivateRequest.class)))
        .thenAnswer(
            inv -> {
              final JobBatchActivateRequest req = inv.getArgument(0);
              sent.add(req);
              final JobBatchActivateResponseRecord resp = new JobBatchActivateResponseRecord();
              resp.keys().add().setValue(77L);
              resp.jobs()
                  .add()
                  .setJobId(77L)
                  .setJobType("t")
                  .setProcessDefinitionKey("p")
                  .setJobKind(
                      com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType
                          .ACTIVITY)
                  .setWorker("w")
                  .setRetries(3);
              return CompletableFuture.completedFuture(okResponse(resp));
            });

    final CountDownLatch done = new CountDownLatch(1);
    final AtomicReference<PullResponse> result = new AtomicReference<>();
    final PullRequest req =
        PullRequest.newBuilder()
            .setType("t")
            .setWorker("w")
            .setMaxBatch(5)
            .setDeadlineMs(2_000)
            .setLockTimeoutMs(45_000)
            .addFetchVariables("orderId")
            .build();
    hub.pullJobs(
        req,
        observer(
            r -> {
              result.set(r);
              done.countDown();
            },
            e -> {},
            () -> {}));

    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
    // 首分区命中后立即返回，不得向其余 2 个分区扇出放大激活
    assertThat(sent).hasSize(1);
    assertThat(sent.getFirst().getValue().getTenantIds())
        .containsExactly(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
    assertThat(sent.getFirst().getValue().getTimeout()).isEqualTo(45_000);
    assertThat(result.get().getJobsCount()).isEqualTo(1);
  }

  @Test
  void cancelRemovesPendingPullFromQueue() {
    when(brokerClient.sendRequest(any(JobBatchActivateRequest.class)))
        .thenAnswer(
            inv -> CompletableFuture.completedFuture(okResponse(new JobBatchActivateResponseRecord())));
    final PullRequest req =
        PullRequest.newBuilder()
            .setType("idle")
            .setMaxBatch(1)
            .setDeadlineMs(30_000)
            .setLockTimeoutMs(10_000)
            .build();
    final Runnable cancel = hub.pullJobs(req, observer(r -> {}, e -> {}, () -> {}));
    assertThat(hub.pendingPullCount()).isEqualTo(1);
    cancel.run();
    assertThat(hub.pendingPullCount()).isEqualTo(0);
  }

  @Test
  void onJobsAvailableDuringProbeTriggersImmediateReprobe() throws Exception {
    final AtomicInteger round = new AtomicInteger();
    final CountDownLatch finished = new CountDownLatch(1);
    final AtomicReference<PullResponse> result = new AtomicReference<>();

    when(brokerClient.sendRequest(any(JobBatchActivateRequest.class)))
        .thenAnswer(
            inv -> {
              final int call = round.incrementAndGet();
              if (call == 1) {
                // 第 1 轮探测在途期间到达 job-ready 信号，探测完 3 个空分区后必须立刻重探，不丢唤醒
                hub.onJobsAvailable("hot");
              }
              final JobBatchActivateResponseRecord resp = new JobBatchActivateResponseRecord();
              if (call == 4) {
                resp.keys().add().setValue(88L);
                resp.jobs()
                    .add()
                    .setJobId(88L)
                    .setJobType("hot")
                    .setProcessDefinitionKey("p")
                    .setJobKind(
                        com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType
                            .ACTIVITY)
                    .setWorker("w")
                    .setRetries(3);
              }
              return CompletableFuture.completedFuture(okResponse(resp));
            });

    hub.pullJobs(
        PullRequest.newBuilder()
            .setType("hot")
            .setMaxBatch(1)
            .setDeadlineMs(30_000)
            .setLockTimeoutMs(5_000)
            .build(),
        observer(
            r -> {
              result.set(r);
              finished.countDown();
            },
            e -> {},
            () -> {}));

    assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(result.get().getJobsCount()).isEqualTo(1);
    assertThat(result.get().getJobs(0).getJobKey()).isEqualTo(88L);
  }

  @Test
  void deliveryStreamRespectsWritabilityProbeAndSerializesNextAndComplete() {
    final AtomicBoolean writable = new AtomicBoolean(false);
    final AtomicBoolean activeCall = new AtomicBoolean(false);
    final AtomicInteger overlaps = new AtomicInteger();
    final StreamObserver<JobDelivery> obs =
        new StreamObserver<>() {
          @Override
          public void onNext(final JobDelivery value) {
            if (!activeCall.compareAndSet(false, true)) {
              overlaps.incrementAndGet();
            }
            activeCall.set(false);
          }

          @Override
          public void onError(final Throwable t) {}

          @Override
          public void onCompleted() {
            if (!activeCall.compareAndSet(false, true)) {
              overlaps.incrementAndGet();
            }
            activeCall.set(false);
          }
        };
    final DeliveryStream stream =
        new DeliveryStream(1, "t", "w", 0, 10_000, List.of("<default>"), List.of(), obs, writable::get);
    assertThat(stream.tryDeliver(JobDelivery.newBuilder().setJobKey(1).build())).isFalse();
    writable.set(true);
    assertThat(stream.tryDeliver(JobDelivery.newBuilder().setJobKey(2).build())).isTrue();
    assertThat(stream.complete()).isTrue();
    assertThat(overlaps.get()).isZero();
  }

  @Test
  void closePublishesEmptySnapshotAndCompletesStreamsAndPulls() {
    final AtomicInteger snapshots = new AtomicInteger();
    final AtomicBoolean streamCompleted = new AtomicBoolean();
    final AtomicReference<PullResponse> pullResp = new AtomicReference<>();
    when(brokerClient.sendRequest(any(JobBatchActivateRequest.class)))
        .thenAnswer(
            inv -> CompletableFuture.completedFuture(okResponse(new JobBatchActivateResponseRecord())));
    hub.setSnapshotChanged(snapshots::incrementAndGet);
    hub.registerStream(
        "t",
        "w",
        0,
        10_000,
        List.of(),
        List.of("x"),
        observer(d -> {}, e -> {}, () -> streamCompleted.set(true)));
    hub.pullJobs(
        PullRequest.newBuilder().setType("t").setMaxBatch(1).setDeadlineMs(30_000).setLockTimeoutMs(5_000).build(),
        observer(pullResp::set, e -> {}, () -> {}));

    assertThat(hub.snapshot().epoch()).isGreaterThan(0L);
    assertThat(hub.snapshot().aggregates().getFirst().sessions().getFirst().tenantIds())
        .containsExactly(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
    hub.close();

    assertThat(streamCompleted.get()).isTrue();
    assertThat(hub.snapshot().aggregates()).isEmpty();
    assertThat(pullResp.get()).isNotNull();
    assertThat(pullResp.get().getJobsList()).isEmpty();
    assertThat(hub.registerStream("t", "w", 0, 10_000, List.of(), List.of(), observer(d -> {}, e -> {}, () -> {})))
        .isEqualTo(-1L);
  }

  @Test
  void deliverPushNeverFallsBackAcrossTenantsEvenForSameWorker() {
    final List<JobDelivery> tenantAReceived = new CopyOnWriteArrayList<>();
    final List<JobDelivery> tenantBReceived = new CopyOnWriteArrayList<>();
    final List<JobDelivery> tenantAFallbackReceived = new CopyOnWriteArrayList<>();

    final long s1 =
        hub.registerStream(
            "payment",
            "default",
            0,
            10_000,
            List.of("tenant-A"),
            List.of(),
            observer(tenantAReceived::add, e -> {}, () -> {}),
            () -> false);
    hub.registerStream(
        "payment",
        "default",
        0,
        10_000,
        List.of("tenant-B"),
        List.of(),
        observer(tenantBReceived::add, e -> {}, () -> {}),
        () -> true);

    final com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord job =
        new com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord()
            .setJobId(901L)
            .setJobType("payment")
            .setTenantId("tenant-A")
            .setProcessInstanceId(100L)
            .setActivityInstanceId(200L)
            .setJobKind(
                com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType.ACTIVITY)
            .setRetries(3);
    final StreamPush push = new StreamPush(s1, "default", 901L, 1, 10_000L, job);

    // s1 不可写，s2 属 tenant-B：严禁跨租户兜底投递
    assertThat(hub.deliverPush(push)).isFalse();
    assertThat(tenantAReceived).isEmpty();
    assertThat(tenantBReceived).isEmpty();

    // 注册同租户 s3（同 worker）后应正常兜底
    hub.registerStream(
        "payment",
        "default",
        0,
        10_000,
        List.of("tenant-A"),
        List.of(),
        observer(tenantAFallbackReceived::add, e -> {}, () -> {}),
        () -> true);
    assertThat(hub.deliverPush(push)).isTrue();
    assertThat(tenantAFallbackReceived).hasSize(1);
    assertThat(tenantBReceived).isEmpty();

    // blank tenantId 按 A4 归一化为 <default>
    final List<JobDelivery> defaultTenantReceived = new CopyOnWriteArrayList<>();
    final long sDef =
        hub.registerStream(
            "payment",
            "default",
            0,
            10_000,
            List.of(""),
            List.of(),
            observer(defaultTenantReceived::add, e -> {}, () -> {}),
            () -> true);
    final com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord blankJob =
        new com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord()
            .setJobId(902L)
            .setJobType("payment")
            .setTenantId(" ")
            .setProcessInstanceId(101L)
            .setActivityInstanceId(201L)
            .setJobKind(
                com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType.ACTIVITY)
            .setRetries(3);
    final StreamPush blankPush = new StreamPush(sDef, "default", 902L, 1, 10_000L, blankJob);
    assertThat(hub.deliverPush(blankPush)).isTrue();
    assertThat(defaultTenantReceived).hasSize(1);
    assertThat(tenantBReceived).isEmpty();
  }

  private static BrokerResponse<JobBatchActivateResponseRecord> okResponse(
      final JobBatchActivateResponseRecord record) {
    @SuppressWarnings("unchecked")
    final BrokerResponse<JobBatchActivateResponseRecord> response = mock(BrokerResponse.class);
    when(response.isSuccess()).thenReturn(true);
    when(response.getValue()).thenReturn(record);
    return response;
  }

  private static <T> StreamObserver<T> observer(
      final java.util.function.Consumer<T> onNext,
      final java.util.function.Consumer<Throwable> onError,
      final Runnable onCompleted) {
    return new StreamObserver<>() {
      @Override
      public void onNext(final T value) {
        onNext.accept(value);
      }

      @Override
      public void onError(final Throwable t) {
        onError.accept(t);
      }

      @Override
      public void onCompleted() {
        onCompleted.run();
      }
    };
  }
}
