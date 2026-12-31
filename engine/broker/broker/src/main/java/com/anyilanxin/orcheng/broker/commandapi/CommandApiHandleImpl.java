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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.broker.commandapi;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.broker.BrokerLoggers;
import com.anyilanxin.orcheng.broker.client.business.TopicUtils;
import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.broker.client.core.ApiRequestReader;
import com.anyilanxin.orcheng.broker.client.core.ApiRequestReaderImpl;
import com.anyilanxin.orcheng.broker.client.core.ApiResponseWriterImpl;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseCodes;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseWriter;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingService;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.RecordAppendEntryFactory;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.CommandApiValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.protocol.common.VersionInfo;
import com.anyilanxin.orcheng.structpack.PackerReader;
import com.anyilanxin.orcheng.structpack.buffer.DirectBufferWriter;
import com.anyilanxin.orcheng.structpack.value.ObjectValue;
import com.anyilanxin.orcheng.utils.CloseableSilently;
import com.anyilanxin.orcheng.utils.VersionUtil;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.collections.Hashing;
import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.IntHashSet;
import org.agrona.collections.Long2ObjectHashMap;
import org.agrona.concurrent.IdGenerator;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;

/**
 * 业务面命令 API 处理句柄默认实现：注册命令处理器并静默关闭。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class CommandApiHandleImpl implements CommandApiHandle, CloseableSilently {
  private static final String ERROR_MSG_MISSING_PARTITON_MAP =
      "Node already unsubscribed from partition %d, this can only happen when atomix does not cleanly remove its handlers.";

  private final MessagingService messagingService;
  private boolean isDiskSpaceAvailable = true;
  private final ConcurrencyControl actor;
  private final Int2ObjectHashMap<Long2ObjectHashMap<PartitionRequest>> partitionsRequestMap;
  // sink 滞后背压闸门（每分区一个；配置禁用或未创建时无条目=闸门不存在）
  private final Int2ObjectHashMap<SinkBackpressureGate> backpressureGates =
      new Int2ObjectHashMap<>();
  // leader 转移窗口中的分区：新命令一律回 NOT_LEADER。与处理器登记同生命周期，退位即清除
  private final IntHashSet leadershipTransferringPartitions = new IntHashSet();
  private final IdGenerator idGenerator;
  private static final Logger LOG = BrokerLoggers.CLUSTER_BUSINESS;
  private final RecordValueMapper valueMapper;
  // Parsed once at construction — VersionUtil.getVersion() is a stable string set at build time.
  private final VersionInfo brokerVersion;
  // Pooled per-call helpers — safe because handleRequest runs inside actor.run(...) (single
  // threaded), and the reader's data buffer is fully consumed by logStreamWriter.tryWrite before
  // the actor task returns.
  private final ApiRequestReaderImpl reusableRequestReader = new ApiRequestReaderImpl();
  private final UnsafeBuffer reusableRequestBuffer = new UnsafeBuffer(0, 0);
  private final RecordMetadata reusableMetadata = new RecordMetadata();
  private final DirectBufferWriter reusableValueWriter = new DirectBufferWriter();
  private final PackerReader reusableFrameValidator = new PackerReader();
  // Pooled response-side helpers — safe for the same reason (sendResponse runs on the same actor).
  // Only the byte[] returned to the client future is allocated fresh per call.
  private final ApiResponseWriterImpl reusableResponseWriter = new ApiResponseWriterImpl();
  private final UnsafeBuffer reusableResponseDataBuffer = new UnsafeBuffer(0, 0);
  private byte[] reusableResponseDataBytes = new byte[0];

  public CommandApiHandleImpl(
      final MessagingService messagingService,
      final IdGenerator idGenerator,
      final ConcurrencyControl actor) {
    this.messagingService = messagingService;
    this.actor = actor;
    this.idGenerator = idGenerator;
    partitionsRequestMap = new Int2ObjectHashMap<>(2000, Hashing.DEFAULT_LOAD_FACTOR);
    valueMapper = DefaultRecordValueMapper.getInstance();
    brokerVersion = VersionInfo.parse(VersionUtil.getVersion());
  }

  @Override
  public void close() {
    // 先失败在途请求：注销处理器后响应无法送回，立即失败避免调用方悬挂到超时
    for (final int partitionId : partitionsRequestMap.keySet().toArray(new Integer[0])) {
      final var requestMap = partitionsRequestMap.get(partitionId);
      if (requestMap != null) {
        requestMap
            .values()
            .forEach(request ->
                request
                    .responseFuture()
                    .completeExceptionally(new IllegalStateException("Command API handle closed")));
      }
      removePartition(partitionId);
    }
  }

  private void removePartition(final int partitionId) {
    removeRequestHandlers(partitionId);
    final var gate = backpressureGates.remove(partitionId);
    if (gate != null) {
      gate.close();
    }
    final var requestMap = partitionsRequestMap.remove(partitionId);
    if (requestMap != null) {
      requestMap.clear();
    }
  }

  /** 注销分区的命令处理器：该分区在本节点的任期到此为止。 */
  private void removeRequestHandlers(final int partitionId) {
    // 转移标记与处理器登记同生命周期：退位即清除，不会留给下一任期
    leadershipTransferringPartitions.remove(partitionId);
    final var topicName =
        TopicUtils.getTopicName(RecordType.COMMAND_API.value(), String.valueOf(partitionId));
    LOG.info("Unsubscribe from topic {}", topicName);
    messagingService.unregisterHandler(topicName);
  }

  private void addRequestHandlers(
      final RaftPartitionShards partitionShards, final EventLogWriter logStreamWriter) {
    final int partitionId = partitionShards.getPartitionId().id();
    final var topicName =
        TopicUtils.getTopicName(RecordType.COMMAND_API.value(), String.valueOf(partitionId));
    LOG.info("subscribe from topic {}", topicName);
    messagingService.registerHandler(
        topicName, (sender, request) -> handleRequest(request, partitionShards, logStreamWriter));
  }

  void registerHandlers(
      final RaftPartitionShards partitionShards,
      final EventLogWriter logStreamWriter,
      final SinkBackpressureGate backpressureGate) {
    actor.run(() -> {
      partitionsRequestMap.computeIfAbsent(
          partitionShards.getPartitionId().id(), _ -> new Long2ObjectHashMap<>());
      final int partitionId = partitionShards.getPartitionId().id();
      final var previousGate =
          backpressureGate == null
              ? backpressureGates.remove(partitionId)
              : backpressureGates.put(partitionId, backpressureGate);
      if (previousGate != null && previousGate != backpressureGate) {
        previousGate.close();
      }
      addRequestHandlers(partitionShards, logStreamWriter);
    });
  }

  /** 绑定分区 sink 最低确认位 supplier（背压闸门信号源，repository 就绪后由 transition 装配） */
  void bindSinkPositionSupplier(final int partitionId, final LongSupplier lowestSinkPosition) {
    actor.run(() -> {
      final var gate = backpressureGates.get(partitionId);
      if (gate != null) {
        gate.bindSinkPositionSupplier(lowestSinkPosition);
      }
    });
  }

  private CompletableFuture<byte[]> handleRequest(
      final byte[] requestBytes,
      final RaftPartitionShards partitionShards,
      final EventLogWriter logStreamWriter) {
    final var completableFuture = new CompletableFuture<byte[]>();
    actor.run(() -> {
      if (!isDiskSpaceAvailable) {
        completableFuture.completeExceptionally(
            new RuntimeException("Broker is out of disk space"));
        return;
      }
      final long requestId = idGenerator.nextId();
      final var requestMap = partitionsRequestMap.get(partitionShards.getPartitionId().id());
      if (requestMap == null) {
        final var errorMsg =
            String.format(ERROR_MSG_MISSING_PARTITON_MAP, partitionShards.getPartitionId().id());
        LOG.trace(errorMsg);
        completableFuture.completeExceptionally(new IllegalStateException(errorMsg));
        return;
      }

      try {
        // 统一响应格式解码
        reusableRequestBuffer.wrap(requestBytes);
        final ApiRequestReaderImpl requestReader = reusableRequestReader;
        requestReader.reset();
        requestReader.wrap(reusableRequestBuffer, 0, reusableRequestBuffer.capacity());

        final var partitionRequest =
            new PartitionRequest(
                completableFuture,
                requestReader.requestType(),
                requestReader.valueType(),
                System.nanoTime() + REQUEST_TTL_NANOS);
        // leader 转移窗口：命令既不进日志也不进请求表，直接回 NOT_LEADER（命令确定没有执行，网关会退避后重新寻址再发）
        if (leadershipTransferringPartitions.contains(partitionShards.getPartitionId().id())) {
          final BrokerResponseWriter<UnifiedRecordValue> response =
              newResponse(null, requestId, partitionShards.getPartitionId().id());
          response.setError(
              BrokerResponseCodes.NOT_LEADER,
              "Partition "
                  + partitionShards.getPartitionId().id()
                  + " is transferring leadership; resend the command to the new leader");
          completableFuture.complete(encodeResponse(partitionRequest, response));
          return;
        }

        requestMap.put(requestId, partitionRequest);
        evictExpiredRequests(requestMap);

        // sink 滞后背压闸门：只拦业务面 USER_COMMAND 入口（本方法即唯一入口），超限立即回 code=2 失败应答
        final var backpressureGate = backpressureGates.get(partitionShards.getPartitionId().id());
        if (backpressureGate != null && !backpressureGate.tryAdmit()) {
          errorResponse(
              BrokerResponseCodes.SINK_BACKPRESSURE,
              "Rejected by sink backpressure gate: sink export backlog reached the configured"
                  + " threshold, retry after the backlog drains",
              partitionShards,
              requestId);
          return;
        }

        // 数据写入日志中
        writeCommand(partitionShards, requestId, logStreamWriter, requestReader);
      } catch (final Exception e) {
        requestMap.remove(requestId);
        completableFuture.completeExceptionally(e);
      }
    });
    return completableFuture;
  }

  private void writeCommand(
      final RaftPartitionShards partitionShards,
      final long requestId,
      final EventLogWriter logStreamWriter,
      final ApiRequestReader requestReader) {

    final ValueType valueType = ValueType.valueOf((short) requestReader.valueType());
    final short lifeCycleValue = (short) requestReader.lifeCycle();
    final ValueLifeCycle lifeCycle =
        ValueLifeCycle.UNKNOWN.value() == lifeCycleValue
            ? ValueLifeCycle.UNKNOWN
            : ValueLifeCycle.fromProtocolValue(valueType, lifeCycleValue);
    // 1) 保留 lifeCycle 注册校验（O(1) 零分配），防止未注册/UNKNOWN 非法命令进入 Raft 日志
    valueMapper.getCacheValueForRead(lifeCycle);

    // 2) 零分配 structpack v2 帧结构校验：防止损坏/截断/尾随脏字节毒化 Raft 日志
    final DirectBuffer rawData = requestReader.data();
    if (rawData == null) {
      throw new IllegalArgumentException("Command payload must not be null for " + lifeCycle);
    }
    final int dataLength = rawData.capacity();
    ObjectValue.validateFrame(rawData, 0, dataLength, reusableFrameValidator);

    // 3) 复用 RecordMetadata（单线程 actor 内由 tryAppend 同步编码拷入帧缓冲）
    final RecordMetadata metadata = reusableMetadata;
    metadata.reset();
    metadata.requestId(requestId);
    metadata.valueType(valueType);
    metadata.valueLifeCycle(lifeCycle);
    metadata.recordType(RecordType.get((short) requestReader.requestType()));
    metadata.brokerVersion(brokerVersion);
    // 传输帧信封 → 日志信封：统一授权元数据转写，任何命令零改动携带
    if (requestReader.authorizationMetadata() != null) {
      metadata.authorizationMetadata(requestReader.authorizationMetadata());
    }
    // 传输帧信封 → 日志信封：请求语言转写（UNSET 原样携带，消费端走集群兜底语言）
    metadata.language(requestReader.language());
    final long key = requestReader.key();

    // 4) 免反序列化零拷贝透传进事件日志，完成后清空视图引用避免长期 pin 住请求字节数组
    reusableValueWriter.wrap(rawData, 0, dataLength);
    final AppendEntry appendEntry =
        key != -1
            ? RecordAppendEntryFactory.ofRaw(key, metadata, reusableValueWriter)
            : RecordAppendEntryFactory.ofRaw(metadata, reusableValueWriter);
    // 直接调用 tryAppend，避免冗余 canAppend 前置检查架空 RejectionReason.FROZEN 分支
    final AppendResult result;
    try {
      result = logStreamWriter.tryAppend(WriteContext.USER_COMMAND, appendEntry);
    } finally {
      reusableValueWriter.reset();
    }
    if (result instanceof final AppendResult.Rejected rejected) {
      switch (rejected.reason()) {
        case FROZEN ->
            errorResponse(
                BrokerResponseCodes.PARTITION_FROZEN,
                "Partition is frozen; resend the command once the partition is resumed",
                partitionShards,
                requestId);
        case CLOSED ->
            errorResponse(
                BrokerResponseCodes.LEADER_STEPPED_DOWN,
                "Event log is closed; resend the command to the new leader",
                partitionShards,
                requestId);
        default ->
            errorResponse(
                BrokerResponseCodes.APPEND_REJECTED,
                "Append of command to the event log was rejected: " + rejected.reason(),
                partitionShards,
                requestId);
      }
    }
  }

  /** 写入日志被拒（流控窗口耗尽/事件日志拒绝追加）时立即回失败应答： 走统一响应路径清理请求登记并让调用方拿到明确失败，而非悬挂至超时。 */
  void errorResponse(
      final int code,
      final String message,
      final RaftPartitionShards partitionShards,
      final long requestId) {
    final BrokerResponseWriter<UnifiedRecordValue> response =
        newResponse(null, requestId, partitionShards.getPartitionId().id());
    response.setError(code, message);
    sendResponse(response);
  }

  @Override
  @SuppressWarnings("unchecked")
  public <Response extends UnifiedRecordValue> BrokerResponseWriter<Response> newResponse(
      final CommandApiValueLifeCycle lifeCycle, final long requestId, final int partitionId) {
    // null lifeCycle = 错误响应（无生命状态）：封装层落 UNKNOWN，与旧版 writer 的默认行为一致
    return new BrokerResponseWriter<>(
        requestId,
        partitionId,
        lifeCycle == null ? -1 : lifeCycle.getValueType().getValue(),
        lifeCycle == null ? ValueLifeCycle.UNKNOWN.value() : lifeCycle.value());
  }

  @Override
  public <Response extends UnifiedRecordValue> void sendResponse(
      final BrokerResponseWriter<Response> response) {
    actor.run(() -> {
      final int partitionId = response.getPartitionId();
      final long requestId = response.getRequestId();
      final var requestMap = partitionsRequestMap.get(partitionId);
      if (requestMap == null) {
        LOG.warn(
            "Node is no longer leader for partition {}, tried to respond on request with id {}",
            partitionId,
            requestId);
        return;
      }
      final var partitionRequest = requestMap.remove(requestId);
      if (partitionRequest != null) {
        if (LOG.isTraceEnabled()) {
          LOG.trace("Send response to request {}", requestId);
        }
        partitionRequest.responseFuture.complete(encodeResponse(partitionRequest, response));
      } else if (LOG.isTraceEnabled()) {
        LOG.trace("Wasn't able to send response to request {}", requestId);
      }
    });
  }

  /** 把应答编码成统一响应格式（actor 线程上调用：复用编码缓冲区）。应答面别回显请求的面别，调用方据此物化结果。 */
  private byte[] encodeResponse(
      final PartitionRequest partitionRequest,
      final BrokerResponseWriter<? extends UnifiedRecordValue> response) {
    // 统一响应
    final ApiResponseWriterImpl apiResponseWriter = reusableResponseWriter.reset();
    apiResponseWriter.requestType(partitionRequest.requestType);
    apiResponseWriter.valueType(partitionRequest.valueType);
    apiResponseWriter.lifeCycle(response.getLifeCycle());
    // 数据
    if (response.isSuccess()) {
      final DirectBuffer rawResponse = response.getRawResponse();
      if (rawResponse != null) {
        apiResponseWriter.data(rawResponse);
      } else {
        final UnifiedRecordValue value = response.getResponse();
        final int valueLength = value.getLength();
        if (reusableResponseDataBytes.length < valueLength) {
          reusableResponseDataBytes = new byte[valueLength];
        }
        reusableResponseDataBuffer.wrap(reusableResponseDataBytes, 0, valueLength);
        value.write(reusableResponseDataBuffer, 0);
        apiResponseWriter.data(reusableResponseDataBuffer);
      }
      apiResponseWriter.success();
    } else {
      apiResponseWriter.fail(response.getCode(), response.getMessage());
    }
    // 统一请求格式编码 byte[]
    final MutableDirectBuffer responseDataBuffer =
        new UnsafeBuffer(new byte[apiResponseWriter.getLength()]);
    apiResponseWriter.write(responseDataBuffer, 0);
    return responseDataBuffer.byteArray();
  }

  /** 标记（或清除）分区处于 leader 转移窗口（actor 线程上调用）：窗口内该分区的新命令一律以 {@code NOT_LEADER} 回绝。 */
  void setLeadershipTransferring(final int partitionId, final boolean transferring) {
    if (transferring) {
      leadershipTransferringPartitions.add(partitionId);
    } else {
      leadershipTransferringPartitions.remove(partitionId);
    }
  }

  public void unregisterHandlers(final RaftPartitionShards partitionShards) {
    final int partitionId = partitionShards.getPartitionId().id();
    // 先终止在途请求再注销处理器：应答要经消息处理器送回调用方，顺序反了调用方会悬挂到超时
    failPendingRequests(partitionShards, partitionId);
    final var gate = backpressureGates.remove(partitionId);
    if (gate != null) {
      gate.close();
    }
    removeRequestHandlers(partitionId);
  }

  /**
   * 退位时终止该分区的全部在途请求：这些命令可能已被新 leader 执行，结果未知，立即失败而不是悬挂到调用方超时。 引擎迟到的应答会在 {@link #sendResponse}
   * 里找不到登记而被丢弃，先到的结果生效。
   */
  private void failPendingRequests(
      final RaftPartitionShards partitionShards, final int partitionId) {
    final var requestMap = partitionsRequestMap.get(partitionId);
    if (requestMap == null) {
      return;
    }
    // 先拷贝请求号：errorResponse 会逐个摘除登记，不能边遍历边删
    final Long[] pendingRequestIds = requestMap.keySet().toArray(new Long[0]);
    if (pendingRequestIds.length == 0) {
      return;
    }
    LOG.warn(
        "Failing {} pending request(s) of partition {}: this node is no longer their leader",
        pendingRequestIds.length,
        partitionId);
    for (final long requestId : pendingRequestIds) {
      errorResponse(
          BrokerResponseCodes.LEADER_STEPPED_DOWN,
          "Leader of partition "
              + partitionId
              + " changed before the command was answered; the command may have been applied",
          partitionShards,
          requestId);
    }
  }

  void onDiskSpaceNotAvailable() {
    isDiskSpaceAvailable = false;
    LOG.debug("Broker is out of disk space. All client requests will be rejected");
  }

  void onDiskSpaceAvailable() {
    isDiskSpaceAvailable = true;
  }

  private static final long REQUEST_TTL_NANOS = java.util.concurrent.TimeUnit.MINUTES.toNanos(5);

  private static void evictExpiredRequests(final Long2ObjectHashMap<PartitionRequest> requestMap) {
    if (requestMap.size() < 64) {
      return;
    }
    final long now = System.nanoTime();
    final java.util.List<Long> expired = new java.util.ArrayList<>();
    requestMap.forEach((id, req) -> {
      if (now - req.deadlineNs() >= 0) {
        expired.add(id);
      }
    });
    for (final Long id : expired) {
      final var removed = requestMap.remove(id);
      if (removed != null) {
        removed
            .responseFuture()
            .completeExceptionally(
                new java.util.concurrent.TimeoutException("Command request expired: " + id));
      }
    }
  }

  record PartitionRequest(
      CompletableFuture<byte[]> responseFuture, int requestType, int valueType, long deadlineNs) {}
}
