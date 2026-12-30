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

import com.anyilanxin.orcheng.gateway.grpc.service.JobServiceOuterClass.JobDelivery;
import com.anyilanxin.orcheng.protocol.gateway.GatewayLoggers;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;

/**
 * 打开的 STREAM worker 句柄：gateway 内部数字 streamId → 响应观察者的映射载体。
 *
 * <p>gRPC {@link StreamObserver} 非线程安全，本类以内部锁串行化 {@code onNext}/{@code onCompleted}， 避免 actor 推送线程与
 * gRPC 关闭线程并发写流导致状态损坏。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DeliveryStream {
  private static final Logger LOG = GatewayLoggers.GATEWAY_LOGGER_JOB;

  private final long streamId;
  private final String jobType;
  private final String worker;
  private final int capacity;
  private final long timeoutMillis;
  private final List<String> tenantIds;
  private final List<String> fetchVariables;
  private final StreamObserver<JobDelivery> observer;
  private final BooleanSupplier writabilityProbe;
  private final AtomicBoolean open = new AtomicBoolean(true);
  private final Object writeLock = new Object();

  public DeliveryStream(
      final long streamId,
      final String jobType,
      final String worker,
      final int capacity,
      final long timeoutMillis,
      final List<String> tenantIds,
      final List<String> fetchVariables,
      final StreamObserver<JobDelivery> observer) {
    this(
        streamId,
        jobType,
        worker,
        capacity,
        timeoutMillis,
        tenantIds,
        fetchVariables,
        observer,
        null);
  }

  public DeliveryStream(
      final long streamId,
      final String jobType,
      final String worker,
      final int capacity,
      final long timeoutMillis,
      final List<String> tenantIds,
      final List<String> fetchVariables,
      final StreamObserver<JobDelivery> observer,
      final BooleanSupplier writabilityProbe) {
    this.streamId = streamId;
    this.jobType = jobType;
    this.worker = worker;
    this.capacity = capacity;
    this.timeoutMillis = timeoutMillis;
    this.tenantIds = tenantIds == null ? List.of() : List.copyOf(tenantIds);
    this.fetchVariables = fetchVariables == null ? List.of() : List.copyOf(fetchVariables);
    this.observer = observer;
    this.writabilityProbe = writabilityProbe;
  }

  public long streamId() {
    return streamId;
  }

  public String jobType() {
    return jobType;
  }

  public String worker() {
    return worker;
  }

  public int capacity() {
    return capacity;
  }

  /** 注册声明的处理超时（ms）：随订阅快照下发，broker 推送路径以此作为激活租期 */
  public long timeoutMillis() {
    return timeoutMillis;
  }

  public List<String> tenantIds() {
    return tenantIds;
  }

  public List<String> fetchVariables() {
    return fetchVariables;
  }

  /** 流是否仍可写出（未关闭、自定义可写探针就绪且 gRPC 流控就绪） */
  public boolean isWritable() {
    if (!open.get()) {
      return false;
    }
    if (writabilityProbe != null && !writabilityProbe.getAsBoolean()) {
      return false;
    }
    if (observer instanceof final ServerCallStreamObserver<?> call) {
      return call.isReady();
    }
    return true;
  }

  /** 推送一条 job；返回 false 表示写不出（已关闭/流控未就绪），由调用方回报失败触发 WITHDRAW */
  public boolean tryDeliver(final JobDelivery delivery) {
    synchronized (writeLock) {
      if (!isWritable()) {
        return false;
      }
      try {
        observer.onNext(delivery);
        return true;
      } catch (final Exception e) {
        LOG.debug("Stream delivery failed, marking closed [stream: {}]", streamId, e);
        open.set(false);
        return false;
      }
    }
  }

  /** 优雅结束下行流（与 {@link #tryDeliver} 在同一锁上串行化）；幂等 */
  public boolean complete() {
    if (!open.compareAndSet(true, false)) {
      return false;
    }
    synchronized (writeLock) {
      try {
        observer.onCompleted();
      } catch (final Exception e) {
        LOG.debug("Stream complete failed [stream: {}]", streamId, e);
      }
    }
    return true;
  }

  /** 关闭句柄：幂等；返回 true 表示本次调用完成了关闭（首次） */
  public boolean close() {
    return open.compareAndSet(true, false);
  }

  public boolean isOpen() {
    return open.get();
  }
}
