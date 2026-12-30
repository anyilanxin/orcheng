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

import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToJsonBytes;

import com.anyilanxin.orcheng.broker.client.business.commandapi.job.request.JobBatchActivateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.StreamPush;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.SubscriptionSnapshot;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.JobDelivery;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.PullRequest;
import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.PullResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.activate.JobBatchActivateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.activate.JobBatchActivateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.activate.JobInfoRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;

/**
 * gateway 本地 job 中枢：客户端流注册表（订阅快照的唯一事实源）+ 长轮询挂起表。
 *
 * <p>拉取（PullJobs 长轮询）采用轮转顺序单分区探测（避免多分区并发放大激活），首个非空响应胜出；全空则挂起， 结合 {@code availableSeq} 防止探测在途期间丢失
 * {@code job-ready} 唤醒；取消或完成后同步移出队列并取消定时器。
 *
 * <p>推送（broker job-stream-push 到达）按稳定会话 ID map O(1) 定位流、同 worker 兜底、跨 worker 不凑合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class GatewayJobHub {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_JOB;

  /** 单次长轮询 maxBatch 上限（clamp 目标区间 [1, 上限]） */
  private static final int MAX_PULL_BATCH = 1_000;

  /** 单次长轮询挂起窗口上限 */
  private static final long MAX_PULL_DEADLINE_MILLIS = 300_000;

  /** 网关启动纪元：确保快速重启（同 MemberId）后快照仍严格大于旧实例 */
  private final long epoch = System.currentTimeMillis();

  private final ConcurrentHashMap<Long, DeliveryStream> streams = new ConcurrentHashMap<>();

  /** jobType → 会话表（稳定会话 ID → 投递流）：流下线只删自身项，空桶同步清理 */
  private final ConcurrentHashMap<String, ConcurrentHashMap<Long, DeliveryStream>> streamsByType =
      new ConcurrentHashMap<>();

  private final ConcurrentHashMap<String, ConcurrentLinkedQueue<PendingPull>> pendingPulls =
      new ConcurrentHashMap<>();

  /** 活跃长轮询全集（close 时用于收口仍在 PROBING 状态、暂未入队的请求）。 */
  private final java.util.Set<PendingPull> activePulls = ConcurrentHashMap.newKeySet();

  /** 每 jobType 的可用信号序号：探测前记录快照，落空准备挂回前校验变化，消除 lost wakeup */
  private final ConcurrentHashMap<String, AtomicLong> availableSeq = new ConcurrentHashMap<>();

  private final ScheduledExecutorService scheduler;
  private final AtomicLong streamIdGenerator = new AtomicLong();
  private final AtomicLong pullIdGenerator = new AtomicLong();
  private final AtomicLong generation = new AtomicLong();
  private final AtomicInteger partitionCursor = new AtomicInteger();
  private final long longPollDefaultMillis;

  private volatile boolean closed = false;
  private volatile BrokerClient brokerClient;

  /** 流注册变化回调（由传输层注册：立即重发订阅快照） */
  private volatile Runnable snapshotChanged = () -> {};

  /** 探测结果落选告警节流时间戳（10s 窗口一次） */
  private final AtomicLong lastProbeDropWarnNs = new AtomicLong();

  /** 探测失败告警节流时间戳（10s 窗口一次） */
  private final AtomicLong lastProbeFailWarnNs = new AtomicLong();

  public GatewayJobHub(final ScheduledExecutorService scheduler, final long longPollDefaultMillis) {
    this.scheduler = scheduler;
    this.longPollDefaultMillis = longPollDefaultMillis;
  }

  public void setBrokerClient(final BrokerClient client) {
    brokerClient = client;
  }

  public void setSnapshotChanged(final Runnable callback) {
    snapshotChanged = callback;
  }

  // ———————— STREAM（聚合订阅快照事实源） ————————

  public long registerStream(
      final String jobType,
      final String worker,
      final int capacity,
      final long timeoutMillis,
      final List<String> tenantIds,
      final List<String> fetchVariables,
      final StreamObserver<JobDelivery> observer) {
    return registerStream(
        jobType, worker, capacity, timeoutMillis, tenantIds, fetchVariables, observer, null);
  }

  /**
   * OpenJobStream 首个请求：注册为一条流（分配网关内稳定会话 ID）。空 tenantIds 显式展开为 {@link
   * TenantOwned#DEFAULT_TENANT_IDENTIFIER}；若网关正在关闭返回 {@code -1}。
   */
  public long registerStream(
      final String jobType,
      final String worker,
      final int capacity,
      final long timeoutMillis,
      final List<String> tenantIds,
      final List<String> fetchVariables,
      final StreamObserver<JobDelivery> observer,
      final BooleanSupplier writabilityProbe) {
    if (closed) {
      return -1L;
    }
    final long streamId = streamIdGenerator.incrementAndGet();
    final String workerName = (worker == null || worker.isEmpty()) ? "stream-" + streamId : worker;
    final List<String> effectiveTenants = normalizeTenants(tenantIds);
    final DeliveryStream handle =
        new DeliveryStream(
            streamId,
            jobType,
            workerName,
            capacity,
            timeoutMillis,
            effectiveTenants,
            fetchVariables,
            observer,
            writabilityProbe);
    streams.put(streamId, handle);
    streamsByType.compute(
        jobType,
        (key, existing) -> {
          final ConcurrentHashMap<Long, DeliveryStream> bucket =
              existing != null ? existing : new ConcurrentHashMap<>();
          bucket.put(streamId, handle);
          return bucket;
        });
    if (closed) {
      removeStream(streamId);
      handle.complete();
      return -1L;
    }
    generation.incrementAndGet();
    snapshotChanged.run();
    LOG.info(
        "Job stream registered [type: {}, worker: {}, stream: {}, tenants: {}]",
        jobType,
        workerName,
        streamId,
        effectiveTenants);
    return streamId;
  }

  /** 全量流注册明细（观测用） */
  public List<StreamInfo> describe() {
    return streams.values().stream()
        .map(stream ->
            new StreamInfo(
                stream.jobType(),
                stream.streamId(),
                stream.worker(),
                stream.capacity(),
                stream.timeoutMillis(),
                stream.tenantIds(),
                stream.fetchVariables()))
        .sorted(Comparator.comparingLong(StreamInfo::streamId))
        .toList();
  }

  /** 一条流注册的完整明细（观测视图） */
  public record StreamInfo(
      String jobType,
      long streamId,
      String worker,
      int capacity,
      long timeoutMillis,
      List<String> tenantIds,
      List<String> fetchVariables) {}

  /** 流关闭（client 断开/出错）：摘除会话并推进快照代次 */
  public void deregisterStream(final long streamId, final String cause) {
    final DeliveryStream handle = removeStream(streamId);
    if (handle == null) {
      return;
    }
    handle.close();
    LOG.info(
        "Job stream deregistered [type: {}, stream: {}, cause: {}]",
        handle.jobType(),
        streamId,
        cause);
  }

  /** 客户端正常结束上行流时优雅关闭下行（通过 {@link DeliveryStream#complete()} 与推送线程串行化） */
  public void completeStream(final long streamId, final String cause) {
    final DeliveryStream handle = removeStream(streamId);
    if (handle == null) {
      return;
    }
    handle.complete();
    LOG.info(
        "Job stream completed [type: {}, stream: {}, cause: {}]",
        handle.jobType(),
        streamId,
        cause);
  }

  private DeliveryStream removeStream(final long streamId) {
    final DeliveryStream handle = streams.remove(streamId);
    if (handle == null) {
      return null;
    }
    streamsByType.compute(
        handle.jobType(),
        (key, sessions) -> {
          if (sessions == null) {
            return null;
          }
          sessions.remove(streamId);
          return sessions.isEmpty() ? null : sessions;
        });
    generation.incrementAndGet();
    snapshotChanged.run();
    return handle;
  }

  /** 当前聚合订阅快照：携带网关启动纪元 {@code epoch} 与单调 {@code generation}，以及每会话的租户与变量偏好。 */
  public SubscriptionSnapshot snapshot() {
    final List<SubscriptionSnapshot.Aggregate> aggregates = new ArrayList<>();
    streamsByType.forEach((jobType, sessions) -> {
      if (sessions.isEmpty()) {
        return;
      }
      final List<SubscriptionSnapshot.Session> members = new ArrayList<>(sessions.size());
      sessions.forEach((sessionId, handle) ->
          members.add(
              new SubscriptionSnapshot.Session(
                  sessionId,
                  handle.worker(),
                  handle.timeoutMillis(),
                  handle.tenantIds(),
                  handle.fetchVariables())));
      aggregates.add(new SubscriptionSnapshot.Aggregate(jobType, members));
    });
    return new SubscriptionSnapshot(epoch, generation.get(), aggregates);
  }

  /** broker 推送到达，三规则分发（先编码一次 {@link JobDelivery} 复用，避免兜底循环重复序列化变量）。 */
  public boolean deliverPush(final StreamPush push) {
    final ConcurrentHashMap<Long, DeliveryStream> sessions =
        streamsByType.get(push.record().getJobType());
    if (sessions == null || sessions.isEmpty()) {
      return false;
    }
    final JobDelivery delivery = toDelivery(push);
    final String tenantId = normalizeTenant(delivery.getTenantId());
    final DeliveryStream handle = sessions.get(push.sessionId());
    if (handle != null
        && handle.worker().equals(push.worker())
        && tenantMatches(handle, tenantId)
        && handle.tryDeliver(delivery)) {
      return true;
    }
    for (final DeliveryStream candidate : sessions.values()) {
      if (candidate.worker().equals(push.worker())
          && tenantMatches(candidate, tenantId)
          && candidate.tryDeliver(delivery)) {
        return true;
      }
    }
    LOG.debug(
        "Push not deliverable, no eligible stream [type: {}, worker: {}, session: {}]",
        push.record().getJobType(),
        push.worker(),
        push.sessionId());
    return false;
  }

  // ———————— PULL（长轮询，轮转顺序单分区探测） ————————

  /**
   * gRPC / REST PullJobs：先校验关闭态与 {@code lockTimeoutMs > 0}，空租户展开为默认租户；
   * 立即轮转顺序单分区探测，全空挂起等待唤醒；挂起超时返回空批。
   */
  public Runnable pullJobs(final PullRequest request, final StreamObserver<PullResponse> observer) {
    return pullJobs(request, observer, null);
  }

  /** gRPC / REST PullJobs（携带调用方编码后的授权元数据，用于异步探测分区时透传至 {@link JobBatchActivateRequest}）。 */
  public Runnable pullJobs(
      final PullRequest request,
      final StreamObserver<PullResponse> observer,
      final DirectBuffer authorizationMetadata) {
    if (closed) {
      observer.onError(
          Status.UNAVAILABLE.withDescription("Gateway is shutting down").asException());
      return () -> {};
    }
    final long lockTimeoutMs = request.getLockTimeoutMs();
    if (lockTimeoutMs <= 0) {
      observer.onError(
          Status.INVALID_ARGUMENT
              .withDescription("PullRequest.lockTimeoutMs must be greater than 0")
              .asException());
      return () -> {};
    }
    final int maxBatch = Math.max(1, Math.min(request.getMaxBatch(), MAX_PULL_BATCH));
    final long deadlineMillis =
        Math.min(
            request.getDeadlineMs() > 0 ? request.getDeadlineMs() : longPollDefaultMillis,
            MAX_PULL_DEADLINE_MILLIS);
    final String worker =
        request.getWorker().isEmpty()
            ? "pull-" + pullIdGenerator.incrementAndGet()
            : request.getWorker();
    final List<String> effectiveTenants = normalizeTenants(request.getTenantIdsList());
    final PullRequest effective =
        PullRequest.newBuilder(request)
            .setMaxBatch(maxBatch)
            .setWorker(worker)
            .setLockTimeoutMs(lockTimeoutMs)
            .clearTenantIds()
            .addAllTenantIds(effectiveTenants)
            .build();
    final PendingPull pending = new PendingPull(effective, observer, null, authorizationMetadata);
    activePulls.add(pending);
    final ScheduledFuture<?> timeoutFuture =
        scheduler.schedule(
            () -> {
              if (finishPull(pending)) {
                respond(pending, List.of());
              }
            },
            deadlineMillis,
            TimeUnit.MILLISECONDS);
    pending.setTimeoutFuture(timeoutFuture);
    if (closed) {
      if (finishPull(pending)) {
        observer.onError(
            Status.UNAVAILABLE.withDescription("Gateway is shutting down").asException());
      }
      return () -> {};
    }
    if (pending.beginProbe()) {
      startProbe(pending);
    }
    return () -> finishPull(pending);
  }

  private boolean finishPull(final PendingPull pending) {
    activePulls.remove(pending);
    return pending.finish();
  }

  /** job-ready 广播到达：推进 {@code availableSeq}（防 lost wakeup）并唤醒队列快照内的挂起请求。 */
  public void onJobsAvailable(final String jobType) {
    availableSeq.computeIfAbsent(jobType, k -> new AtomicLong()).incrementAndGet();
    final ConcurrentLinkedQueue<PendingPull> queue = pendingPulls.get(jobType);
    if (queue == null) {
      return;
    }
    final int toWake = queue.size();
    for (int i = 0; i < toWake; i++) {
      final PendingPull pending = queue.poll();
      if (pending == null) {
        break;
      }
      if (pending.beginProbe()) {
        startProbe(pending);
      }
    }
  }

  /** 开始一轮轮转顺序单分区探测（记录发起前 {@code availableSeq}）。 */
  private void startProbe(final PendingPull pending) {
    if (!pending.isActive()) {
      return;
    }
    final BrokerClient client = brokerClient;
    if (client == null) {
      repark(pending, seqOf(pending.request().getType()));
      return;
    }
    final var topology = client.getTopologyManager().getTopology();
    final List<PartitionId> partitions =
        topology == null ? List.of() : List.copyOf(topology.getActivePartitions());
    if (partitions.isEmpty()) {
      repark(pending, seqOf(pending.request().getType()));
      return;
    }
    final long observedSeq = seqOf(pending.request().getType());
    final int startIndex = Math.floorMod(partitionCursor.getAndIncrement(), partitions.size());
    probeNextPartition(client, pending, partitions, startIndex, 0, observedSeq);
  }

  private void probeNextPartition(
      final BrokerClient client,
      final PendingPull pending,
      final List<PartitionId> partitions,
      final int startIndex,
      final int stepIndex,
      final long observedSeq) {
    if (!pending.isActive()) {
      return;
    }
    final int size = partitions.size();
    if (stepIndex >= size) {
      // 全分区探测完毕：若探测期间有新的 job-ready 信号到达则立即重探一轮，避免 lost wakeup
      if (seqOf(pending.request().getType()) != observedSeq && pending.isActive()) {
        startProbe(pending);
      } else {
        repark(pending, observedSeq);
      }
      return;
    }
    final PartitionId partitionId = partitions.get((startIndex + stepIndex) % size);
    final PullRequest request = pending.request();
    final JobBatchActivateRequest activate =
        new JobBatchActivateRequest(request.getType())
            .setWorker(request.getWorker())
            .setMaxJobsToActivate(request.getMaxBatch())
            .setTimeout(request.getLockTimeoutMs())
            .setTenantIds(request.getTenantIdsList());
    activate.setPartitionId(partitionId.id());
    if (pending.authorizationMetadata() != null) {
      activate.setAuthorizationMetadata(pending.authorizationMetadata());
    }
    if (!request.getFetchVariablesList().isEmpty()) {
      activate.setVariables(request.getFetchVariablesList());
    }
    client
        .<JobBatchActivateRequestRecord, JobBatchActivateResponseRecord>sendRequest(activate)
        .whenComplete((response, error) -> {
          if (error != null || response == null || !response.isSuccess()) {
            warnProbeFailThrottled(request.getType(), partitionId.id(), error);
          }
          final List<JobInfoRecordValue> jobs =
              (error == null && response != null && response.isSuccess())
                  ? response.getValue().getJobs()
                  : List.of();
          final List<Long> jobKeys =
              (error == null && response != null && response.isSuccess())
                  ? response.getValue().getJobKeys()
                  : List.of();
          if (!jobs.isEmpty()) {
            deliverProbeResult(request.getType(), pending, jobs, jobKeys);
            return;
          }
          probeNextPartition(client, pending, partitions, startIndex, stepIndex + 1, observedSeq);
        })
        .exceptionally(ex -> {
          LOG.error("Unexpected error while handling job activate probe response", ex);
          return null;
        });
  }

  private long seqOf(final String jobType) {
    final AtomicLong seq = availableSeq.get(jobType);
    return seq == null ? 0L : seq.get();
  }

  /** 首个非空响应胜出；若请求已被超时/取消则丢弃等待分区到期扫描回收（不跨请求转交归属）。 */
  private void deliverProbeResult(
      final String jobType,
      final PendingPull source,
      final List<JobInfoRecordValue> jobs,
      final List<Long> jobKeys) {
    if (finishPull(source)) {
      respond(source, deliveries(jobs, jobKeys));
      return;
    }
    warnProbeDropThrottled(jobType, jobs.size());
  }

  private void warnProbeDropThrottled(final String jobType, final int jobs) {
    final long nowNs = System.nanoTime();
    final long last = lastProbeDropWarnNs.get();
    if (nowNs - last < TimeUnit.SECONDS.toNanos(10)
        || !lastProbeDropWarnNs.compareAndSet(last, nowNs)) {
      return;
    }
    LOG.warn(
        "Probe result arrived with no waiting request, jobs await deadline disposal [type: {}, jobs: {}]",
        jobType,
        jobs);
  }

  private void warnProbeFailThrottled(
      final String jobType, final int partitionId, final Throwable error) {
    final long nowNs = System.nanoTime();
    final long last = lastProbeFailWarnNs.get();
    if (nowNs - last < TimeUnit.SECONDS.toNanos(10)
        || !lastProbeFailWarnNs.compareAndSet(last, nowNs)) {
      return;
    }
    LOG.warn(
        "Job activate probe failed, treated as empty batch [type: {}, partition: {}, error: {}]",
        jobType,
        partitionId,
        error != null ? error.toString() : "response rejected");
  }

  /** 挂回队列（StoreLoad 协议：入队后复检 closed 与 availableSeq，消除探测收尾与唤醒之间的 lost wakeup）。 */
  private void repark(final PendingPull pending, final long observedSeq) {
    if (closed) {
      if (finishPull(pending)) {
        respond(pending, List.of());
      }
      return;
    }
    if (pending.repark()) {
      final String type = pending.request().getType();
      final ConcurrentLinkedQueue<PendingPull> queue =
          pendingPulls.computeIfAbsent(type, k -> new ConcurrentLinkedQueue<>());
      pending.bindQueue(queue);
      queue.add(pending);
      if (closed) {
        queue.remove(pending);
        if (finishPull(pending)) {
          respond(pending, List.of());
        }
        return;
      }
      // 并发 finish 可能发生在 add 之前，复检避免僵尸残留
      if (!pending.isActive()) {
        queue.remove(pending);
        activePulls.remove(pending);
        return;
      }
      // 入队后复检 availableSeq，兜住检查与入队之间的 job-ready 信号
      if (seqOf(type) != observedSeq && queue.remove(pending) && pending.beginProbe()) {
        startProbe(pending);
      }
    }
  }

  private void respond(final PendingPull pending, final List<JobDelivery> jobs) {
    final PullResponse.Builder builder = PullResponse.newBuilder();
    builder.addAllJobs(jobs);
    try {
      pending.observer().onNext(builder.build());
      pending.observer().onCompleted();
    } catch (final Exception e) {
      LOG.debug("Long-poll response failed (client gone?)", e);
    }
  }

  /** 网关优雅停机：拒接新流/新拉取，先发布空快照，再逐条优雅结束活跃流和挂起长轮询。 */
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    final List<DeliveryStream> activeStreams = new ArrayList<>(streams.values());
    streams.clear();
    streamsByType.clear();
    generation.incrementAndGet();
    snapshotChanged.run();
    for (final DeliveryStream stream : activeStreams) {
      stream.complete();
    }
    for (final PendingPull pending : new ArrayList<>(activePulls)) {
      if (finishPull(pending)) {
        respond(pending, List.of());
      }
    }
    for (final var entry : pendingPulls.entrySet()) {
      final ConcurrentLinkedQueue<PendingPull> queue = entry.getValue();
      PendingPull pending;
      while ((pending = queue.poll()) != null) {
        if (finishPull(pending)) {
          respond(pending, List.of());
        }
      }
    }
    pendingPulls.clear();
  }

  public int streamCount() {
    return streams.size();
  }

  public int pendingPullCount() {
    return pendingPulls.values().stream().mapToInt(ConcurrentLinkedQueue::size).sum();
  }

  private static String normalizeTenant(final String tenantId) {
    return (tenantId == null || tenantId.isBlank())
        ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
        : tenantId;
  }

  private static boolean tenantMatches(final DeliveryStream stream, final String tenantId) {
    return stream.tenantIds().contains(tenantId);
  }

  private static List<String> normalizeTenants(final List<String> tenantIds) {
    if (tenantIds == null || tenantIds.isEmpty()) {
      return List.of(TenantOwned.DEFAULT_TENANT_IDENTIFIER);
    }
    return tenantIds.stream().map(GatewayJobHub::normalizeTenant).distinct().toList();
  }

  // ———————— gRPC 投递映射 ————————

  private static List<JobDelivery> deliveries(
      final List<JobInfoRecordValue> jobs, final List<Long> jobKeys) {
    final List<JobDelivery> out = new ArrayList<>(jobs.size());
    for (int i = 0; i < jobs.size(); i++) {
      out.add(toDelivery(jobs.get(i), jobKeys.get(i)));
    }
    return out;
  }

  /** 拉取响应 → 投递 */
  static JobDelivery toDelivery(final JobInfoRecordValue info, final long jobKey) {
    return JobDelivery.newBuilder()
        .setJobKey(jobKey)
        .setType(orEmpty(info.getJobType()))
        .setTenantId(orEmpty(info.getTenantId()))
        .setProcessInstanceId(info.getProcessInstanceId())
        .setElementId(orEmpty(info.getActivityDefinitionKey()))
        .setWorker(orEmpty(info.getWorker()))
        .setRetries(info.getRetries())
        .setDeadline(info.getDeadline())
        .setActivityInstanceId(info.getActivityInstanceId())
        .setJobKind(info.getJobKind() == null ? -1 : info.getJobKind().ordinal())
        .setListenerEventType(-1)
        .setVariables(jsonBytes(info.getVariablesBuffer()))
        .build();
  }

  /** 流推送 → 投递（完整 JobRecord 随行） */
  static JobDelivery toDelivery(final StreamPush push) {
    final JobRecord record = push.record();
    return JobDelivery.newBuilder()
        .setJobKey(push.jobKey())
        .setType(orEmpty(record.getJobType()))
        .setTenantId(orEmpty(BufferUtil.bufferAsString(record.getTenantIdBuffer())))
        .setProcessInstanceId(record.getProcessInstanceId())
        .setElementId(orEmpty(BufferUtil.bufferAsString(record.getActivityDefinitionKeyBuffer())))
        .setWorker(orEmpty(push.worker()))
        .setRetries(record.getRetries())
        .setDeadline(push.deadline())
        .setActivityInstanceId(record.getActivityInstanceId())
        .setJobKind(record.getJobKind() == null ? -1 : record.getJobKind().ordinal())
        .setListenerEventType(-1)
        .setVariables(jsonBytes(record.getVariablesBuffer()))
        .build();
  }

  private static String orEmpty(final String s) {
    return s == null ? "" : s;
  }

  private static ByteString jsonBytes(final DirectBuffer msgpack) {
    if (msgpack == null) {
      return ByteString.EMPTY;
    }
    final byte[] json = convertToJsonBytes(msgpack);
    return json.length == 0 ? ByteString.EMPTY : ByteString.copyFrom(json);
  }

  /** 单个挂起的长轮询请求。状态机：QUEUED → PROBING → QUEUED / DONE； 终态胜出时立即取消定时任务并从队列移出，消除僵尸对象与定时器堆积。 */
  private static final class PendingPull {
    private final PullRequest request;
    private final StreamObserver<PullResponse> observer;
    private final DirectBuffer authorizationMetadata;
    private final AtomicReference<PullState> state = new AtomicReference<>(PullState.QUEUED);
    private volatile ConcurrentLinkedQueue<PendingPull> queue;
    private volatile ScheduledFuture<?> timeoutFuture;

    private PendingPull(
        final PullRequest request,
        final StreamObserver<PullResponse> observer,
        final ConcurrentLinkedQueue<PendingPull> queue,
        final DirectBuffer authorizationMetadata) {
      this.request = request;
      this.observer = observer;
      this.queue = queue;
      this.authorizationMetadata = authorizationMetadata;
    }

    DirectBuffer authorizationMetadata() {
      return authorizationMetadata;
    }

    void bindQueue(final ConcurrentLinkedQueue<PendingPull> queue) {
      this.queue = queue;
    }

    void setTimeoutFuture(final ScheduledFuture<?> timeoutFuture) {
      this.timeoutFuture = timeoutFuture;
      if (!isActive() && timeoutFuture != null) {
        timeoutFuture.cancel(false);
      }
    }

    PullRequest request() {
      return request;
    }

    StreamObserver<PullResponse> observer() {
      return observer;
    }

    boolean isActive() {
      return state.get() != PullState.DONE;
    }

    /** 响应/超时/取消胜出（QUEUED/PROBING → DONE），同时取消定时器并移出队列 */
    boolean finish() {
      if (state.getAndSet(PullState.DONE) == PullState.DONE) {
        return false;
      }
      final ScheduledFuture<?> future = timeoutFuture;
      if (future != null) {
        future.cancel(false);
      }
      final ConcurrentLinkedQueue<PendingPull> currentQueue = queue;
      if (currentQueue != null) {
        currentQueue.remove(this);
      }
      return true;
    }

    boolean beginProbe() {
      return state.compareAndSet(PullState.QUEUED, PullState.PROBING);
    }

    boolean repark() {
      return state.compareAndSet(PullState.PROBING, PullState.QUEUED);
    }
  }

  private enum PullState {
    QUEUED,
    PROBING,
    DONE
  }
}
