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
package com.anyilanxin.orcheng.broker.client.jobstream;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.PushResult;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.StreamPush;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.SubscriptionSnapshot;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.SubscriptionSnapshot.Session;
import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterCommunicationService;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterEventService;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import org.agrona.concurrent.ManyToOneConcurrentLinkedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * job 流协调器：按网关分桶持有订阅权威集，扁平化派生 jobType → 会话推送点列表（跨网关合并）只读视图，向引擎提供单游标轮转选点（含租户过滤、网关软熔断、最近失败流排除）、
 * 非阻塞合流推送与短窗口广播节流。
 *
 * <p>订阅同步搭车 SWIM 元数据通道：网关携带 {@code (epoch, generation)} 写入本地成员属性，broker 按字典序幂等合并，防止网关快速重启时
 * generation 归零导致快照被丢弃；网关成员离线由集群成员监听方调 {@link #removeGateway(MemberId)} 摘桶并清理熔断状态。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class JobStreamCoordinator extends Actor {
  private static final Logger LOG = LoggerFactory.getLogger(JobStreamCoordinator.class);

  /** 推送出站队列深度上限：超限视为网关僵死，直接走失败回退（job 回 READY 可被其他消费者取走） */
  private static final int MAX_OUTBOUND_DEPTH = 8192;

  private static final Duration PUSH_TIMEOUT = Duration.ofSeconds(10);

  /** 网关连续传输/超时失败达阈值后短暂熔断，避免 SWIM 摘除窗口期内持续把 1/N 推送投给故障网关 */
  private static final int GATEWAY_FAILURE_THRESHOLD = 3;

  private static final long GATEWAY_CIRCUIT_OPEN_NANOS = TimeUnit.SECONDS.toNanos(5);

  /** job-ready 广播按 jobType 合并节流窗口（首沿立即发，窗口内后续合并并在窗口末补发尾沿） */
  private static final long ANNOUNCE_COALESCE_MILLIS = 30L;

  private static final long ANNOUNCE_COALESCE_NANOS =
      TimeUnit.MILLISECONDS.toNanos(ANNOUNCE_COALESCE_MILLIS);

  /** 最近推送失败流排除记录上限与 TTL：避免单流故障重推死循环 */
  private static final int MAX_RECENT_FAILURES = 4096;

  private static final long RECENT_FAILURE_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);

  /** actor 线程独占：按网关分桶的订阅权威集 */
  private final Map<MemberId, GatewayBucket> buckets = new HashMap<>();

  /** 扁平化只读视图（actor 线程重建，引擎线程并发读）：jobType → 跨网关合并的会话推送点列表 */
  private volatile Map<String, List<PushPoint>> byType = Map.of();

  /** 每 jobType 轮转游标（引擎线程并发递增；重建视图时清理已无订阅的类型） */
  private final ConcurrentHashMap<String, AtomicInteger> cursors = new ConcurrentHashMap<>();

  /** 网关级轻量熔断状态 */
  private final ConcurrentHashMap<String, GatewayCircuit> gatewayCircuits =
      new ConcurrentHashMap<>();

  /** 最近推送失败的 (gateway, sessionId) 记录：按 jobKey 排除刚失败的流，防止 WITHDRAW 原地重推死循环 */
  private final Map<Long, FailedTarget> recentFailures =
      Collections.synchronizedMap(
          new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(final Map.Entry<Long, FailedTarget> eldest) {
              return size() > MAX_RECENT_FAILURES;
            }
          });

  /** 广播节流状态：按 jobType 记录最近广播时间与尾沿补发占位 */
  private final ConcurrentHashMap<String, AnnounceState> announceStates = new ConcurrentHashMap<>();

  private final ManyToOneConcurrentLinkedQueue<PendingPush> outbound =
      new ManyToOneConcurrentLinkedQueue<>();
  private final AtomicInteger outboundDepth = new AtomicInteger();
  private final AtomicBoolean drainScheduled = new AtomicBoolean(false);

  private final ClusterCommunicationService communication;

  private volatile BiConsumer<StreamPush, Throwable> failureHandler =
      (push, failure) -> LOG.warn("job {} 推送失败: {}", push.jobKey(), failure);

  public JobStreamCoordinator(final ClusterCommunicationService communication) {
    this.communication = communication;
  }

  public void setFailureHandler(final BiConsumer<StreamPush, Throwable> handler) {
    this.failureHandler = handler;
  }

  @Override
  public String getName() {
    return "job-stream-coordinator";
  }

  // ===== 订阅合并（actor 线程） =====

  /** 网关快照到达（SWIM 元数据通道解析后转入）：按 {@code (epoch, generation)} 字典序幂等合并。 */
  public void applySnapshot(final MemberId gateway, final SubscriptionSnapshot snapshot) {
    actor.run(
        () -> {
          final GatewayBucket existing = buckets.get(gateway);
          if (existing != null && !isNewer(snapshot, existing)) {
            return; // 乱序迟到旧快照（反熵重拉等场景），无害忽略
          }

          final Map<String, List<Session>> sessionsByType = new HashMap<>();
          for (final SubscriptionSnapshot.Aggregate aggregate : snapshot.aggregates()) {
            final String jobType = aggregate.jobType();
            if (jobType == null || jobType.isEmpty()) {
              LOG.warn("网关 {} 聚合注册 jobType 为空, 忽略该聚合", gateway);
              continue;
            }
            if (aggregate.sessions() == null || aggregate.sessions().isEmpty()) {
              LOG.warn("网关 {} 聚合注册 sessions 为空, 忽略该聚合 [type: {}]", gateway, jobType);
              continue;
            }
            sessionsByType.put(jobType, List.copyOf(aggregate.sessions()));
          }

          buckets.put(
              gateway, new GatewayBucket(snapshot.epoch(), snapshot.generation(), sessionsByType));
          rebuildView();
        });
  }

  private static boolean isNewer(
      final SubscriptionSnapshot incoming, final GatewayBucket existing) {
    if (incoming.epoch() != existing.epoch()) {
      return incoming.epoch() > existing.epoch();
    }
    return incoming.generation() > existing.generation();
  }

  /** 网关成员离线：删桶重建视图并清除其熔断状态（由集群成员监听方转发） */
  public void removeGateway(final MemberId gateway) {
    actor.run(
        () -> {
          gatewayCircuits.remove(gateway.id());
          if (buckets.remove(gateway) != null) {
            LOG.info("网关 {} 离开, 移除其订阅桶", gateway);
            rebuildView();
          }
        });
  }

  private void rebuildView() {
    final Map<String, List<PushPoint>> merged = new HashMap<>();
    for (final Map.Entry<MemberId, GatewayBucket> entry : buckets.entrySet()) {
      final String gateway = entry.getKey().id();
      entry
          .getValue()
          .sessionsByType()
          .forEach(
              (jobType, sessions) -> {
                final List<PushPoint> points =
                    merged.computeIfAbsent(jobType, key -> new ArrayList<>(sessions.size()));
                for (final Session session : sessions) {
                  points.add(
                      new PushPoint(
                          gateway,
                          session.sessionId(),
                          session.worker(),
                          session.timeoutMillis(),
                          List.copyOf(session.tenantIds()),
                          List.copyOf(session.fetchVariables())));
                }
              });
    }
    byType = Map.copyOf(merged);
    cursors.keySet().retainAll(merged.keySet());
  }

  // ===== 引擎线程调用（无锁读 + 非阻塞投递） =====

  /** 只读观测视图：jobType → 跨网关合并的会话推送点列表（不可变快照，任意线程安全读取）。 */
  public Map<String, List<PushPoint>> mergedByType() {
    return byType;
  }

  /** 单游标轮转选点（无 jobKey 排除场景，兼容调用）。 */
  public Optional<PushPoint> select(final String jobType) {
    return select(-1L, jobType, null);
  }

  /**
   * 单游标轮转选点：按 {@code tenantId} 过滤订阅、跳过处于熔断冷却期的网关及该 {@code jobKey} 刚刚推送失败过的流。 选定即绑定归属（会话的
   * worker）——引擎侧按它落 lockOwner，推送时随载荷下发同一会话 ID 供网关 map O(1) 定位。
   */
  public Optional<PushPoint> select(
      final long jobKey, final String jobType, final String tenantId) {
    final List<PushPoint> points = byType.get(jobType);
    if (points == null || points.isEmpty()) {
      return Optional.empty();
    }
    final long nowNs = System.nanoTime();
    final FailedTarget failed = lookupRecentFailure(jobKey, nowNs);
    final int size = points.size();
    final int start =
        Math.floorMod(
            cursors.computeIfAbsent(jobType, key -> new AtomicInteger()).getAndIncrement(), size);
    for (int offset = 0; offset < size; offset++) {
      final PushPoint candidate = points.get((start + offset) % size);
      if (!matchesTenant(candidate, tenantId)) {
        continue;
      }
      if (failed != null
          && failed.gatewayMemberId().equals(candidate.gatewayMemberId())
          && failed.sessionId() == candidate.sessionId()) {
        continue;
      }
      if (isGatewayCircuitOpen(candidate.gatewayMemberId(), nowNs)) {
        continue;
      }
      return Optional.of(candidate);
    }
    return Optional.empty();
  }

  private static boolean matchesTenant(final PushPoint candidate, final String tenantId) {
    final String normalized = tenantId == null || tenantId.isBlank() ? "<default>" : tenantId;
    if (candidate.tenantIds().isEmpty()) {
      return "<default>".equals(normalized);
    }
    return candidate.tenantIds().contains(normalized);
  }

  private FailedTarget lookupRecentFailure(final long jobKey, final long nowNs) {
    if (jobKey < 0) {
      return null;
    }
    final FailedTarget failed = recentFailures.get(jobKey);
    if (failed == null) {
      return null;
    }
    if (nowNs - failed.failedAtNs() > RECENT_FAILURE_TTL_NANOS) {
      recentFailures.remove(jobKey, failed);
      return null;
    }
    return failed;
  }

  private boolean isGatewayCircuitOpen(final String gatewayMemberId, final long nowNs) {
    final GatewayCircuit circuit = gatewayCircuits.get(gatewayMemberId);
    if (circuit == null || !circuit.open.get()) {
      return false;
    }
    final long openUntil = circuit.openUntilNs.get();
    if (openUntil - nowNs > 0) {
      return true;
    }
    circuit.open.set(false);
    return false;
  }

  private void recordGatewaySuccess(final String gatewayMemberId) {
    final GatewayCircuit circuit = gatewayCircuits.get(gatewayMemberId);
    if (circuit != null) {
      circuit.consecutiveFailures.set(0);
      circuit.open.set(false);
      circuit.openUntilNs.set(0L);
    }
  }

  private void recordGatewayFailure(final String gatewayMemberId) {
    final GatewayCircuit circuit =
        gatewayCircuits.computeIfAbsent(gatewayMemberId, k -> new GatewayCircuit());
    if (circuit.consecutiveFailures.incrementAndGet() >= GATEWAY_FAILURE_THRESHOLD) {
      circuit.openUntilNs.set(System.nanoTime() + GATEWAY_CIRCUIT_OPEN_NANOS);
      circuit.open.set(true);
      LOG.warn(
          "网关 {} 连续推送失败 {} 次, 暂熔断 {}s",
          gatewayMemberId,
          circuit.consecutiveFailures.get(),
          TimeUnit.NANOSECONDS.toSeconds(GATEWAY_CIRCUIT_OPEN_NANOS));
    }
  }

  /** 非阻塞投递（引擎副作用线程）；出站队列超限直接走失败处理 */
  public void enqueue(final String gatewayMemberId, final StreamPush push) {
    if (outboundDepth.incrementAndGet() > MAX_OUTBOUND_DEPTH) {
      outboundDepth.decrementAndGet();
      recordGatewayFailure(gatewayMemberId);
      fail(
          new PendingPush(gatewayMemberId, push),
          new IllegalStateException("推送出站队列已满(> " + MAX_OUTBOUND_DEPTH + ")"));
      return;
    }
    outbound.offer(new PendingPush(gatewayMemberId, push));
    scheduleDrain();
  }

  /** 按 jobType 短窗口合并节流广播：距上次广播超过 30ms 时立即发送（零额外延迟）；窗口内后续调用合并，窗口末补发一次尾沿广播不漏通知。 */
  public void announceAvailable(final String jobType, final ClusterEventService eventService) {
    final AnnounceState state = announceStates.computeIfAbsent(jobType, k -> new AnnounceState());
    final long nowNs = System.nanoTime();
    final long lastNs = state.lastSentNs.get();
    if (nowNs - lastNs >= ANNOUNCE_COALESCE_NANOS
        && state.lastSentNs.compareAndSet(lastNs, nowNs)) {
      eventService.broadcast(JobStreamSubjects.READY, jobType);
      return;
    }
    if (state.trailingScheduled.compareAndSet(false, true)) {
      // actor.schedule 必须在 actor 线程内调用（announceAvailable 可能来自引擎副作用线程）
      actor.run(
          () ->
              actor.schedule(
                  Duration.ofMillis(ANNOUNCE_COALESCE_MILLIS),
                  () -> {
                    state.trailingScheduled.set(false);
                    state.lastSentNs.set(System.nanoTime());
                    eventService.broadcast(JobStreamSubjects.READY, jobType);
                    if (announceStates.size() > 1024 && !byType.containsKey(jobType)) {
                      announceStates.remove(jobType, state);
                    }
                  }));
    }
  }

  // ===== actor 线程 =====

  private void scheduleDrain() {
    if (drainScheduled.compareAndSet(false, true)) {
      actor.run(this::drainOutbound);
    }
  }

  private void drainOutbound() {
    drainScheduled.set(false);
    PendingPush pending;
    while ((pending = outbound.poll()) != null) {
      outboundDepth.decrementAndGet();
      send(pending);
    }
    if (!outbound.isEmpty()) {
      scheduleDrain();
    }
  }

  private void send(final PendingPush pending) {
    final CompletableFuture<PushResult> reply;
    try {
      reply =
          communication.send(
              JobStreamSubjects.PUSH,
              pending.push(),
              JobStreamWireCodec::encodePush,
              JobStreamWireCodec::decodeResult,
              MemberId.from(pending.gatewayMemberId()),
              PUSH_TIMEOUT);
    } catch (final Exception e) {
      // 同步异常（如 Aeron 发送队列满）不得打断 drainOutbound，且必须触发 WITHDRAW 回退与网关降权
      recordGatewayFailure(pending.gatewayMemberId());
      fail(pending, e);
      return;
    }
    reply.whenComplete(
        (result, error) -> {
          if (error != null) {
            recordGatewayFailure(pending.gatewayMemberId());
            fail(pending, error);
          } else if (result == null || !result.delivered()) {
            // 单会话不可写/已下线仅记最近失败流，不触发整个网关熔断
            fail(pending, new IllegalStateException(result == null ? "无应答" : result.reason()));
          } else {
            recordGatewaySuccess(pending.gatewayMemberId());
            recentFailures.remove(pending.push().jobKey());
          }
        });
  }

  private void fail(final PendingPush pending, final Throwable failure) {
    recentFailures.put(
        pending.push().jobKey(),
        new FailedTarget(pending.gatewayMemberId(), pending.push().sessionId(), System.nanoTime()));
    LOG.debug(
        "job {} 推送未送达 [gateway: {}, worker: {}, session: {}]",
        pending.push().jobKey(),
        pending.gatewayMemberId(),
        pending.push().worker(),
        pending.push().sessionId());
    failureHandler.accept(pending.push(), failure);
  }

  /** 推送点（也是 byType 扁平索引的条目形态）：目标网关 + 稳定会话 ID + worker + 处理超时 + 租户范围 + 期望水合变量 */
  public record PushPoint(
      String gatewayMemberId,
      long sessionId,
      String worker,
      long timeoutMillis,
      List<String> tenantIds,
      List<String> fetchVariables) {}

  /** 单条在途推送（目标网关 + 原始载荷） */
  private record PendingPush(String gatewayMemberId, StreamPush push) {}

  /** 网关订阅桶（actor 线程独占）：含启动纪元与代次 */
  private record GatewayBucket(
      long epoch, long generation, Map<String, List<Session>> sessionsByType) {}

  /** 网关级熔断状态 */
  private static final class GatewayCircuit {
    final AtomicInteger consecutiveFailures = new AtomicInteger();
    final AtomicBoolean open = new AtomicBoolean();
    final AtomicLong openUntilNs = new AtomicLong();
  }

  /** 单条 job 最近一次失败的投递目标 */
  private record FailedTarget(String gatewayMemberId, long sessionId, long failedAtNs) {}

  /** 单类型 job-ready 广播节流状态 */
  private static final class AnnounceState {
    final AtomicLong lastSentNs = new AtomicLong(System.nanoTime() - ANNOUNCE_COALESCE_NANOS);
    final AtomicBoolean trailingScheduled = new AtomicBoolean(false);
  }
}
