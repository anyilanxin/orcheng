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
package com.anyilanxin.orcheng.engine.bpmn.command.signal.processor;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeSerialProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.ImmutableSignalEventRepository;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * 信号订阅关联命令处理器：信号广播后触发匹配订阅。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class SignalSubscriptionCorrelateProcessor
    extends LogEventDistributeSerialProcessor<SignalDistributeCorrelateRecord> {
  /** 单条 Raft 事务内联展开的信号订阅上限；超过部分经续批命令分块推进，遵守集合展开批驱动铁律。 */
  static final int MAX_INLINE_FANOUT = 100;

  private final LogEventWriter writer;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final ProcessDefinitionBehavior processDefinitionBehavior;
  protected final ImmutableSignalEventRepository subscriptionSignal;
  protected final ImmutableActivityInstanceRepository activityInstance;
  protected final ImmutableProcessInstanceRepository processInstance;
  private final DistributeSerialBehavior distributeSerialBehavior;

  public SignalSubscriptionCorrelateProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    final Behavior behavior = writer.behavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    processDefinitionBehavior = behavior.processDefinitionBehavior();
    bpmnResource = repository.bpmnResourceRepository();
    subscriptionSignal = repository.signalEventRepository();
    activityInstance = repository.instanceRepository();
    processInstance = repository.processInstanceRepository();
    distributeSerialBehavior = behavior.distributeSerialBehavior();
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return SignalDistributeCorrelateLifeCycle.CREATE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeAckConfirmLifeCycle() {
    return SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRM;
  }

  @Override
  public ValueLifeCycle processRecordDistributeCompleteConfirmLifeCycle() {
    return SignalDistributeCorrelateLifeCycle.CORRELATE_COMPLETE_CONFIRM;
  }

  @Override
  public void processRecordNew(final BusinessLogRecord<SignalDistributeCorrelateRecord> record) {
    final SignalDistributeCorrelateRecord value = record.getValue();
    writer.addEvent(
        value.getDistributeSignalSubscriptionId(),
        SignalDistributeCorrelateLifeCycle.CREATED,
        record.getRequestId(),
        value);

    final long filterProcessInstanceId = value.getProcessInstanceId();
    // 先收集拷贝再逐条处理，避免在 whileEqualPrefix 迭代期间因 CORRELATED/CANCELED 同步删列族并覆写复用 buffer
    final List<SignalSubscriptionRecord> matched = new ArrayList<>();
    // 关联开始启动事件（指定了 processInstanceId 或非 1 分区冷启动追赶期未开闸时跳过全局启动订阅）
    if (filterProcessInstanceId <= 0 && writer.timerChecker().isStartTimerGateOpen()) {
      final List<SignalSubscriptionRecord> startMatched = new ArrayList<>();
      subscriptionSignal.visitorStartSignal(
          value.getSignalName(),
          value.getTenantId(),
          subscriptionRecord -> {
            final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
            copy.cloneFrom(subscriptionRecord);
            startMatched.add(copy);
            return true;
          });
      for (final SignalSubscriptionRecord sub : startMatched) {
        sub.setVariables(value.getVariablesBuffer());
        if (processSignal(sub, record.getRequestId())) {
          value.subscriptionRecord().add().cloneFrom(sub);
        }
      }
    }

    // 关联活动/边界事件：按 (tenantId, signalName, signalSubscriptionId) 游标分块，每批最多扫描并处理 MAX_INLINE_FANOUT 条
    final long nextCursor = processActivitySignalBatch(value, 0L, record.getRequestId(), -1L);
    if (nextCursor > 0) {
      // 中间块若有命中先持久化明细；最终收口延后到最后一块完成（避免前块 0 命中提前 FAILED 或重复广播）
      if (!value.subscriptionRecord().isEmpty()) {
        value.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
        writer.addEvent(
            value.getDistributeSignalSubscriptionId(),
            SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
            record.getRequestId(),
            value);
      }
      enqueueContinuation(value, nextCursor, record.getRequestId(), -1L);
      return;
    }

    // 指定 processInstanceId 且本分区持有该实例时直接收口，不再触发全分区广播
    if (filterProcessInstanceId > 0 && processInstance.getRecord(filterProcessInstanceId) != null) {
      final SignalDistributeCorrelateLifeCycle endLifeCycle =
          value.subscriptionRecord().isEmpty()
              ? SignalDistributeCorrelateLifeCycle.FAILED
              : SignalDistributeCorrelateLifeCycle.CORRELATED;
      value.setLifeCycle(endLifeCycle);
      writer.addEvent(
          value.getDistributeSignalSubscriptionId(), endLifeCycle, record.getRequestId(), value);
      return;
    }

    // 记录关联信息
    if (!value.subscriptionRecord().isEmpty()) {
      value.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
      writer.addEvent(
          value.getDistributeSignalSubscriptionId(),
          SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
          record.getRequestId(),
          value);
    }

    // 分发关联其他活动（由 DistributeSerialDistributeStartProcessor 对信号并行扇出）
    value.subscriptionRecord().reset();

    distributeSerialBehavior.addDistributeSerial(
        this, value.getDistributeSignalSubscriptionId(), true, true, record.getRequestId(), value);
  }

  @Override
  public void processRecordDistribute(
      final BusinessLogRecord<SignalDistributeCorrelateRecord> record) {
    final SignalDistributeCorrelateRecord value = record.getValue();
    final long operationReference = record.getOperationReferenceKey();
    final long cursor = record.getBatchOperationReferenceKey();
    final boolean isContinuation = cursor > 0;
    if (isContinuation) {
      // 清空续批命令中携带的 1 条游标哨兵，避免混入 CORRELATE_CONFIRMED 明细或 ACK 载荷
      value.subscriptionRecord().reset();
    }

    // 跨分区首块重试幂等防重：按 distributeId(D) 查已处理记录；进行中静默等待续批收口，严禁提前发部分 ACK 或派生重复续批链
    if (!isContinuation && operationReference > 0) {
      final Optional<SignalDistributeCorrelateRecord> existing =
          subscriptionSignal.queryCorrelate(operationReference);
      if (existing.isPresent()) {
        final SignalDistributeCorrelateRecord prev = existing.get();
        if (prev.getLifeCycle() == SignalDistributeCorrelateLifeCycle.CORRELATED) {
          prev.subscriptionRecord().reset();
          for (final SignalSubscriptionRecord detail :
              subscriptionSignal.queryCorrelateDetail(operationReference)) {
            prev.subscriptionRecord().add().cloneFrom(detail);
          }
          distributeSerialBehavior.distributeSerialOkAck(this, record, prev);
        } else if (prev.getLifeCycle() == SignalDistributeCorrelateLifeCycle.FAILED) {
          distributeSerialBehavior.distributeSerialFailAck(this, record);
        }
        // 非终态（进行中标记）直接静默忽略，等待续批完成后统一发送最终 ACK
        return;
      }
    }

    final long startAfterId = isContinuation ? cursor : 0L;
    final long nextCursor =
        processActivitySignalBatch(value, startAfterId, record.getRequestId(), operationReference);
    final boolean chunkHasMatches = !value.subscriptionRecord().isEmpty();

    if (nextCursor > 0) {
      if (operationReference > 0) {
        // 远端首块进入分块即落「进行中」标记（剔除 variables 载荷），阻止重试提前 ACK 或重复续批
        final SignalDistributeCorrelateRecord marker = copyWithoutVariables(value, false);
        marker.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE);
        writer.addEvent(
            operationReference,
            SignalDistributeCorrelateLifeCycle.CREATED,
            record.getRequestId(),
            marker);
        if (chunkHasMatches) {
          // 中间分块命中时仅持久化精简明细（剔除变量载荷），待最终块统一收口回 ACK
          final SignalDistributeCorrelateRecord detailMarker = copyWithoutVariables(value, true);
          detailMarker.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE);
          writer.addEvent(
              operationReference,
              SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
              record.getRequestId(),
              detailMarker);
        }
      } else if (chunkHasMatches) {
        // 源分区本地续批：先暂存本块命中明细，待最后一块汇总收口
        value.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
        writer.addEvent(
            value.getDistributeSignalSubscriptionId(),
            SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
            record.getRequestId(),
            value);
      }
      enqueueContinuation(value, nextCursor, record.getRequestId(), operationReference);
      return;
    }

    // 分区内本地续批最后一块完成：汇总全部块命中结果并收口
    if (operationReference <= 0) {
      final List<SignalSubscriptionRecord> prevDetails =
          subscriptionSignal.queryCorrelateDetail(value.getDistributeSignalSubscriptionId());
      final boolean hasAnyMatch = chunkHasMatches || !prevDetails.isEmpty();
      if (chunkHasMatches) {
        value.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
        writer.addEvent(
            value.getDistributeSignalSubscriptionId(),
            SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
            record.getRequestId(),
            value);
      }
      final long filterProcessInstanceId = value.getProcessInstanceId();
      if (filterProcessInstanceId > 0
          && processInstance.getRecord(filterProcessInstanceId) != null) {
        final SignalDistributeCorrelateLifeCycle endLifeCycle =
            hasAnyMatch
                ? SignalDistributeCorrelateLifeCycle.CORRELATED
                : SignalDistributeCorrelateLifeCycle.FAILED;
        for (final SignalSubscriptionRecord prevDetail : prevDetails) {
          value.subscriptionRecord().add().cloneFrom(prevDetail);
        }
        value.setLifeCycle(endLifeCycle);
        writer.addEvent(
            value.getDistributeSignalSubscriptionId(), endLifeCycle, record.getRequestId(), value);
        return;
      }
      value.subscriptionRecord().reset();
      distributeSerialBehavior.addDistributeSerial(
          this,
          value.getDistributeSignalSubscriptionId(),
          true,
          true,
          record.getRequestId(),
          value);
      return;
    }

    final List<SignalSubscriptionRecord> prevDetails =
        isContinuation ? subscriptionSignal.queryCorrelateDetail(operationReference) : List.of();
    final boolean hasAnyMatch = chunkHasMatches || !prevDetails.isEmpty();

    // 幂等标记按 distributeId(D) 落盘，剔除 variables 载荷防远端无界存储膨胀
    final SignalDistributeCorrelateRecord marker = copyWithoutVariables(value, false);
    marker.setLifeCycle(
        hasAnyMatch
            ? SignalDistributeCorrelateLifeCycle.CORRELATED
            : SignalDistributeCorrelateLifeCycle.FAILED);
    writer.addEvent(
        operationReference,
        SignalDistributeCorrelateLifeCycle.CREATED,
        record.getRequestId(),
        marker);
    if (chunkHasMatches) {
      final SignalDistributeCorrelateRecord detailMarker = copyWithoutVariables(value, true);
      detailMarker.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATED);
      writer.addEvent(
          operationReference,
          SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
          record.getRequestId(),
          detailMarker);
    }

    if (hasAnyMatch) {
      for (final SignalSubscriptionRecord prevDetail : prevDetails) {
        value.subscriptionRecord().add().cloneFrom(prevDetail);
      }
      distributeSerialBehavior.distributeSerialOkAck(this, record, value);
    } else {
      distributeSerialBehavior.distributeSerialFailAck(this, record);
    }
  }

  private static SignalDistributeCorrelateRecord copyWithoutVariables(
      final SignalDistributeCorrelateRecord src, final boolean includeDetails) {
    final SignalDistributeCorrelateRecord copy =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(src.getDistributeSignalSubscriptionId())
            .setSignalName(src.getSignalNameBuffer())
            .setProcessInstanceId(src.getProcessInstanceId())
            .setTenantId(src.getTenantIdBuffer())
            .setLifeCycle(src.getLifeCycle());
    if (includeDetails) {
      final org.agrona.concurrent.UnsafeBuffer emptyVars =
          new org.agrona.concurrent.UnsafeBuffer(new byte[0]);
      for (final SignalSubscriptionRecord detail : src.subscriptionRecord()) {
        final SignalSubscriptionRecord dCopy = copy.subscriptionRecord().add();
        dCopy.cloneFrom(detail);
        dCopy.setVariables(emptyVars);
      }
    }
    return copy;
  }

  /**
   * 游标分块扫描并处理最多 {@link #MAX_INLINE_FANOUT} 条活动信号订阅（避免在迭代期间同步删列族并覆写复用 buffer）。
   *
   * @return 仍有后续订阅时返回本批最后一个 {@code signalSubscriptionId} 作为排他游标；已扫完返回 {@code -1L}
   */
  private long processActivitySignalBatch(
      final SignalDistributeCorrelateRecord target,
      final long afterSubscriptionId,
      final long requestId,
      final long operationReference) {
    final long filterProcessInstanceId = target.getProcessInstanceId();
    final List<SignalSubscriptionRecord> batch = new ArrayList<>(MAX_INLINE_FANOUT + 1);
    final boolean[] hasMore = {false};
    subscriptionSignal.visitorSignalAfter(
        target.getSignalName(),
        target.getTenantId(),
        afterSubscriptionId,
        subscriptionRecord -> {
          if (filterProcessInstanceId > 0
              && subscriptionRecord.getProcessInstanceId() != filterProcessInstanceId) {
            return true;
          }
          if (batch.size() >= MAX_INLINE_FANOUT) {
            hasMore[0] = true;
            return false;
          }
          final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
          copy.cloneFrom(subscriptionRecord);
          batch.add(copy);
          return true;
        });

    // 确定性排序：中断型边界事件/事件子流程优先，阻断同批 FIFO 队列内同宿主后续边界双触发
    batch.sort(
        Comparator.comparingInt(
            sub ->
                (sub.getSignalType() == SignalSubscriptionType.BOUNDARY_EVENT
                            || sub.getSignalType() == SignalSubscriptionType.EVENT_SUB_PROCESS)
                        && sub.isInterrupting()
                    ? 0
                    : 1));
    final Set<Long> interruptedHosts = new HashSet<>();
    for (final SignalSubscriptionRecord sub : batch) {
      if (sub.getSignalType() == SignalSubscriptionType.BOUNDARY_EVENT
          && interruptedHosts.contains(sub.getActivityInstanceId())) {
        continue;
      }
      sub.setVariables(target.getVariablesBuffer());
      if (processSignal(sub, requestId)) {
        if (sub.getSignalType() == SignalSubscriptionType.BOUNDARY_EVENT && sub.isInterrupting()) {
          interruptedHosts.add(sub.getActivityInstanceId());
        }
        target.subscriptionRecord().add().cloneFrom(sub);
      }
    }
    return hasMore[0] ? batch.getLast().getSignalSubscriptionId() : -1L;
  }

  /** 排入 O(1) 恒定大小的游标续批命令：仅携带 1 条哨兵记录存游标 ID，并写入 {@code batchOperationReference}。 */
  private void enqueueContinuation(
      final SignalDistributeCorrelateRecord source,
      final long cursorSubscriptionId,
      final long requestId,
      final long operationReference) {
    final SignalDistributeCorrelateRecord continuation =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(source.getDistributeSignalSubscriptionId())
            .setSignalName(source.getSignalNameBuffer())
            .setProcessInstanceId(source.getProcessInstanceId())
            .setTenantId(source.getTenantIdBuffer())
            .setVariables(source.getVariablesBuffer())
            .setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
    continuation.subscriptionRecord().add().setSignalSubscriptionId(cursorSubscriptionId);
    final long continuationKey =
        operationReference > 0 ? source.getDistributeSignalSubscriptionId() : writer.nextShardKey();
    writer.addCommand(
        continuationKey,
        SignalDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE,
        requestId,
        operationReference,
        cursorSubscriptionId,
        continuation);
  }

  @Override
  public void processRecordDistributeAckConfirm(
      final BusinessLogRecord<SignalDistributeCorrelateRecord> record) {
    final SignalDistributeCorrelateRecord value = record.getValue();
    value.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);

    writer.addEvent(
        record.getKey(),
        SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
        record.getRequestId(),
        value);

    value.subscriptionRecord().reset();
    if (writer
        .getRepository()
        .distributeSerialRepository()
        .haveDistributeAck(record.getOperationReferenceKey())) {
      // 信号并行扇出仍有其他目标分区在途：等待其余 ACK 或超时 checker 重投，避免 O(P²) 重复广播
      return;
    }
    ackConfirmToDistributeComplete(record);
  }

  @Override
  public void processRecordDistributeCompleteConfirm(
      final BusinessLogRecord<SignalDistributeCorrelateRecord> record) {
    final Optional<SignalDistributeCorrelateRecord> signalDistributeCorrelateRecord =
        subscriptionSignal.queryCorrelate(record.getKey());
    if (signalDistributeCorrelateRecord.isPresent()) {
      final SignalDistributeCorrelateRecord correlateRecord = signalDistributeCorrelateRecord.get();
      if (correlateRecord.getLifeCycle()
          == SignalDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED) {
        correlateRecord.setLifeCycle(SignalDistributeCorrelateLifeCycle.CORRELATED);
        final List<SignalSubscriptionRecord> signalSubscriptionRecords =
            subscriptionSignal.queryCorrelateDetail(
                correlateRecord.getDistributeSignalSubscriptionId());
        for (final SignalSubscriptionRecord signalSubscriptionRecord : signalSubscriptionRecords) {
          correlateRecord.subscriptionRecord().add().cloneFrom(signalSubscriptionRecord);
        }
        writer.addEvent(
            correlateRecord.getDistributeSignalSubscriptionId(),
            SignalDistributeCorrelateLifeCycle.CORRELATED,
            record.getRequestId(),
            correlateRecord);
        return;
      }
    }
    final SignalDistributeCorrelateRecord value = record.getValue();
    value.setLifeCycle(SignalDistributeCorrelateLifeCycle.FAILED);
    writer.addEvent(
        value.getDistributeSignalSubscriptionId(),
        SignalDistributeCorrelateLifeCycle.FAILED,
        record.getRequestId(),
        value);
  }

  private boolean processSignal(final SignalSubscriptionRecord value, final long requestId) {
    final SignalSubscriptionType signalType = value.getSignalType();
    if (signalType == SignalSubscriptionType.PROCESS_START_EVENT) {
      if (!processDefinitionBehavior.isStartEventDefinitionActive(
          value.getProcessDefinitionId(), value.getProcessDefinitionKey(), value.getTenantId())) {
        writer.addEvent(
            value.getSignalSubscriptionId(),
            SignalSubscriptionLifeCycle.CANCELED,
            requestId,
            value);
        return false;
      }
      final long processInstanceId = writer.nextShardKey();
      final ProcessInstanceRecord instanceRecord =
          new ProcessInstanceRecord()
              .setProcessInstanceId(processInstanceId)
              .setRootProcessInstanceId(processInstanceId)
              .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATING)
              .setBusinessKey("")
              .setStartUserId("SYSTEM")
              .setVariables(value.getVariablesBuffer())
              .setStartActivityDefinitionKey(value.getActivityDefinitionKey())
              .setProcessDefinitionId(value.getProcessDefinitionId())
              .setProcessDefinitionKey(value.getProcessDefinitionKey())
              .setTenantId(value.getTenantIdBuffer());
      // 创建流程实例命令
      writer.addCommand(
          instanceRecord.getProcessInstanceId(),
          ProcessInstanceLifeCycle.ACTIVATING,
          requestId,
          instanceRecord);
    } else if (signalType == SignalSubscriptionType.EVENT_SUB_PROCESS) {
      // 防止同批信号广播内中断型事件子流程先触发卸载兄弟订阅后，滞后拷贝再次触发
      if (subscriptionSignal.query(value.getSignalSubscriptionId()).isEmpty()) {
        return false;
      }
      final long processInstanceId = value.getProcessInstanceId();
      final long parentId = value.getActivityInstanceId();
      final ActivityInstanceRecord espRecord;
      if (parentId == processInstanceId) {
        final ProcessInstanceRecord piRecord = processInstance.getRecord(parentId);
        if (isProcessUnavailable(piRecord)) {
          writer.addEvent(
              value.getSignalSubscriptionId(),
              SignalSubscriptionLifeCycle.CANCELED,
              requestId,
              value);
          return false;
        }
        espRecord =
            new ActivityInstanceRecord()
                .setProcessInstanceId(processInstanceId)
                .setRootProcessInstanceId(piRecord.getRootProcessInstanceId())
                .setProcessDefinitionId(piRecord.getProcessDefinitionId())
                .setProcessDefinitionKey(piRecord.getProcessDefinitionKeyBuffer())
                .setTenantId(piRecord.getTenantIdBuffer());
      } else {
        final ActivityInstanceRecord parentActivity = activityInstance.getRecord(parentId);
        if (isActivityUnavailable(parentActivity)) {
          writer.addEvent(
              value.getSignalSubscriptionId(),
              SignalSubscriptionLifeCycle.CANCELED,
              requestId,
              value);
          return false;
        }
        espRecord = parentActivity.copyBase();
      }
      final ProcessDefinitionRuntime processDefinition =
          bpmnResource.getRuntime(value.getProcessDefinitionId());
      final BpmnStartEvent startEvent =
          processDefinition
              .executableProcess()
              .getElementById(value.getActivityDefinitionKey(), BpmnStartEvent.class);
      final BpmnContainer eventSubProcess =
          processDefinition
              .executableProcess()
              .getElementById(startEvent.getEventSubProcessId(), BpmnContainer.class);
      espRecord
          .setActivityInstanceId(writer.nextShardKey(processInstanceId))
          .setParentActivityInstanceId(parentId)
          .setStartActivityInstanceId(parentId)
          .setStartActivityDefinitionKey(startEvent.getId())
          .setActivityDefinitionKey(eventSubProcess.getId())
          .setActivityDefinitionName(eventSubProcess.getName())
          .setActivityDefinitionType(BpmnElementType.EVENT_SUB_PROCESS)
          .setSequenceCounter(processInstance.getSequenceCounter(processInstanceId));
      // 严格 BPMN 2.0.2 §10.4.2：事件载荷写入事件子流程自身隔离作用域
      variableBehavior.variableUpdate(requestId, espRecord, value.getVariablesBuffer());
      writer.addCommand(
          espRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.ACTIVATING,
          requestId,
          espRecord);
      if (value.isInterrupting()) {
        // 先同步删除胜出订阅并立即卸载同父容器下全部兄弟事件子流程订阅，阻断同批广播重复触发/互杀
        writer.addEvent(
            value.getSignalSubscriptionId(),
            SignalSubscriptionLifeCycle.CORRELATED,
            requestId,
            value);
        catchEventBehavior.unsubscribeEventSubProcesses(parentId, requestId);
      }
      // 非中断型事件子流程保留订阅，支持并发多次触发
      return true;
    } else {
      final ActivityInstanceRecord instanceRecord =
          activityInstance.getRecord(value.getActivityInstanceId());
      if (isActivityUnavailable(instanceRecord)) {
        writer.addEvent(
            value.getSignalSubscriptionId(),
            SignalSubscriptionLifeCycle.CANCELED,
            requestId,
            value);
        return false;
      }

      if (signalType == SignalSubscriptionType.ACTIVITY) {
        if (instanceRecord.getActivityDefinitionType() == BpmnElementType.EVENT_BASED_GATEWAY) {
          // 防止同批信号广播内多个兄弟分支先后命中同一网关
          if (subscriptionSignal.query(value.getSignalSubscriptionId()).isEmpty()) {
            return false;
          }
          writer.addEvent(
              value.getSignalSubscriptionId(),
              SignalSubscriptionLifeCycle.CORRELATED,
              requestId,
              value);
          catchEventBehavior.completeEventBasedGatewayBranch(
              instanceRecord,
              value.getActivityDefinitionKey(),
              value.getVariablesBuffer(),
              requestId);
          return true;
        }
        // 严格 BPMN 2.0.2 §10.4.2：载荷仅写入事件自身局部作用域（合并更新并校验保留前缀）
        variableBehavior.variableUpdate(requestId, instanceRecord, value.getVariablesBuffer());
        writer.addCommand(
            instanceRecord.getActivityInstanceId(),
            ActivityInstanceLifeCycle.COMPLETING,
            requestId,
            instanceRecord);
      } else if (signalType == SignalSubscriptionType.BOUNDARY_EVENT) {
        // 如果是中断，则需要先结束引用活动实例；否则直接发起边界事件（由边界事件创建批处理中断）
        final ProcessDefinitionRuntime processDefinition =
            bpmnResource.getRuntime(value.getProcessDefinitionId());
        final BpmnCatchEventElement catchEvent =
            processDefinition
                .executableProcess()
                .getElementById(value.getActivityDefinitionKey(), BpmnCatchEventElement.class);
        final ActivityInstanceRecord newActivityInstanceRecord = instanceRecord.copyBase();
        newActivityInstanceRecord.setStartActivityDefinitionKey(
            instanceRecord.getActivityDefinitionKey());
        newActivityInstanceRecord.setStartActivityInstanceId(
            instanceRecord.getActivityInstanceId());
        newActivityInstanceRecord.setActivityInstanceId(
            writer.nextShardKey(instanceRecord.getProcessInstanceId()));
        newActivityInstanceRecord.setActivityDefinitionKey(value.getActivityDefinitionKeyBuffer());
        newActivityInstanceRecord.setActivityDefinitionName(catchEvent.getName());
        newActivityInstanceRecord.setActivityDefinitionType(catchEvent.getElementType());
        newActivityInstanceRecord.setParentActivityInstanceId(
            instanceRecord.getParentActivityInstanceId());
        newActivityInstanceRecord.setSequenceCounter(
            processInstance.getSequenceCounter(newActivityInstanceRecord.getProcessInstanceId()));

        // 严格 BPMN 2.0.2 §10.4.2：载荷写入边界事件自身局部作用域，严禁覆盖宿主活动变量
        variableBehavior.variableUpdate(
            requestId, newActivityInstanceRecord, value.getVariablesBuffer());

        writer.addCommand(
            newActivityInstanceRecord.getActivityInstanceId(),
            ActivityInstanceLifeCycle.ACTIVATING,
            requestId,
            newActivityInstanceRecord);
        if (!value.isInterrupting()) {
          // 非中断边界事件保留订阅，支持宿主存活期间多次触发
          return true;
        }
      } else {
        throw new IllegalStateException("Unsupported signal subscription type: " + signalType);
      }
    }
    writer.addEvent(
        value.getSignalSubscriptionId(), SignalSubscriptionLifeCycle.CORRELATED, requestId, value);
    return true;
  }

  private static boolean isProcessUnavailable(final ProcessInstanceRecord record) {
    if (record == null) {
      return true;
    }
    final ProcessInstanceState state = record.getState();
    if (state == ProcessInstanceState.COMPLETED
        || state == ProcessInstanceState.CANCEL
        || state == ProcessInstanceState.CANCELED
        || state == ProcessInstanceState.TERMINATING
        || state == ProcessInstanceState.TERMINATED) {
      return true;
    }
    final ProcessInstanceLifeCycle lifeCycle = record.getLifeCycle();
    return lifeCycle == ProcessInstanceLifeCycle.COMPLETING
        || lifeCycle == ProcessInstanceLifeCycle.COMPLETED
        || lifeCycle == ProcessInstanceLifeCycle.CANCEL
        || lifeCycle == ProcessInstanceLifeCycle.CANCELED
        || lifeCycle == ProcessInstanceLifeCycle.TERMINATING
        || lifeCycle == ProcessInstanceLifeCycle.TERMINATED;
  }

  private static boolean isActivityUnavailable(final ActivityInstanceRecord record) {
    if (record == null) {
      return true;
    }
    final ActivityInstanceState state = record.getState();
    if (state == ActivityInstanceState.COMPLETED || state == ActivityInstanceState.TERMINATED) {
      return true;
    }
    final ActivityInstanceLifeCycle lifeCycle = record.getLifeCycle();
    return lifeCycle == ActivityInstanceLifeCycle.COMPLETING
        || lifeCycle == ActivityInstanceLifeCycle.COMPLETING_AFTER
        || lifeCycle == ActivityInstanceLifeCycle.COMPLETED
        || lifeCycle == ActivityInstanceLifeCycle.TERMINATING
        || lifeCycle == ActivityInstanceLifeCycle.TERMINATING_AFTER
        || lifeCycle == ActivityInstanceLifeCycle.TERMINATED;
  }

  @Override
  public ValueType valueType() {
    return ValueType.SIGNAL_DISTRIBUTE_CORRELATE;
  }
}
