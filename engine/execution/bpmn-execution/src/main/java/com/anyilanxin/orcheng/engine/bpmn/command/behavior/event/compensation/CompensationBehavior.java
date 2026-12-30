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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.compensation;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnActivity;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCompensation;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnFlowElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMultiInstanceBody;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.ImmutableCompensationEventRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import java.util.List;
import java.util.Optional;
import org.agrona.DirectBuffer;

/**
 * 补偿协调子系统（Coordinator + LIFO 状态流转）：
 *
 * <ul>
 *   <li>正常完成登记：按优先级 {@code 补偿边界处理器 > 补偿事件子流程 > 默认子流程内部逆序补偿} 落库 {@code CREATED} 订阅；
 *   <li>同步触发（{@code waitForCompletion=true}）：通过 RocksDB LIFO 逆序索引 O(1) 每次仅弹出 1 条，完成后回调推进下一条；
 *   <li>异步触发（{@code waitForCompletion=false}）：投递 {@code ACTIVATE_COMPENSATION_ASYNC} 批命令，每轮认领并激活 1
 *       条防 OOM；
 *   <li>事务回滚（{@code CancelEndEvent}）：恒同步等待全部在途与剩余 {@code CREATED} 订阅完成后再触发 {@code
 *       CancelBoundaryEvent}；
 *   <li>终态清理：根流程终态触发有界分批游标清理批，严禁单条命令无界删除。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class CompensationBehavior {
  private static final int CLEANUP_BATCH_LIMIT = 50;

  private final LogEventWriter writer;
  private final ImmutableCompensationEventRepository compensationRepo;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final VariableBehavior variableBehavior;
  private final BatchBehavior batchBehavior;

  public CompensationBehavior(
      final LogEventWriter writer,
      final VariableBehavior variableBehavior,
      final BatchBehavior batchBehavior) {
    this.writer = writer;
    this.variableBehavior = variableBehavior;
    this.batchBehavior = batchBehavior;
    final ImmutableBusinessRepository repository = writer.getRepository();
    this.compensationRepo = repository.compensationEventRepository();
    this.activityInstance = repository.instanceRepository();
    this.processInstance = repository.processInstanceRepository();
    this.bpmnResource = repository.bpmnResourceRepository();
  }

  /** 活动正常完成时登记可补偿订阅（若该活动本身正在执行补偿处理器，则返回 {@code false} 不再重复登记）。 */
  public void registerIfCompensable(final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    final var runtime = bpmnResource.getRuntime(value.getProcessDefinitionId());
    if (runtime != null && !runtime.executableProcess().hasCompensation()) {
      return;
    }
    final long activityInstanceId = value.getActivityInstanceId();
    final long scopeId = value.getParentActivityInstanceId();
    if (isCompensationHandlerExecution(scopeId, activityInstanceId)) {
      return;
    }
    // 多实例外层体本身完成时：各已完成迭代已各自登记订阅（含迁至 miBody 的补偿边界），外层只登记 DEFAULT_SUB_PROCESS
    if (value.getActivityDefinitionType() == BpmnElementType.MULTI_INSTANCE_BODY) {
      if (compensationRepo
          .findNextCreatedInScope(activityInstanceId, null, Long.MAX_VALUE)
          .isPresent()) {
        saveCreatedSubscription(
            value,
            scopeId,
            new HandlerResolution(CompensationHandlerType.DEFAULT_SUB_PROCESS, ""),
            activityContext.getRequestId());
      }
      return;
    }
    final BpmnProcess process =
        runtime != null
            ? runtime.executableProcess()
            : bpmnResource.getRuntime(value.getProcessDefinitionId()).executableProcess();
    final HandlerResolution handler = resolveHandler(process, value);
    if (handler == null) {
      return;
    }
    saveCreatedSubscription(value, scopeId, handler, activityContext.getRequestId());
  }

  private void saveCreatedSubscription(
      final ActivityInstanceRecord value,
      final long scopeId,
      final HandlerResolution handler,
      final long requestId) {
    final long subId = writer.nextShardKey(value.getProcessInstanceId());
    final long completionSeq = processInstance.getSequenceCounter(value.getProcessInstanceId());
    final CompensationSubscriptionRecord record =
        new CompensationSubscriptionRecord()
            .setCompensationSubscriptionId(subId)
            .setProcessInstanceId(value.getProcessInstanceId())
            .setProcessDefinitionId(value.getProcessDefinitionId())
            .setProcessDefinitionKey(value.getProcessDefinitionKeyBuffer())
            .setScopeActivityInstanceId(scopeId)
            .setCompensableActivityInstanceId(value.getActivityInstanceId())
            .setCompensableActivityDefinitionKey(value.getActivityDefinitionKeyBuffer())
            .setCompensationHandlerId(handler.handlerId())
            .setHandlerType(handler.handlerType())
            .setThrowActivityInstanceId(-1L)
            .setCompensationActivityInstanceId(-1L)
            .setCompletionSeq(completionSeq)
            .setWaitForCompletion(true)
            .setTenantId(value.getTenantIdBuffer())
            .setState(CompensationSubscriptionLifeCycle.CREATED)
            .setCancelRollback(false);
    writer.addEvent(subId, CompensationSubscriptionLifeCycle.CREATED, requestId, record);
  }

  /**
   * 活动完成收口拦截：若完成的活动实例是一个正在执行的补偿处理器，则结清对应订阅并推进下一项或恢复等待方。
   *
   * @return {@code true} 表示该活动是补偿处理器且已接管收口；{@code false} 表示普通活动继续正常流转
   */
  public boolean handleIfCompensationHandlerCompleted(final ActivityContent activityContext) {
    final ActivityInstanceRecord completedActivity = activityContext.getValue();
    final var runtime = bpmnResource.getRuntime(completedActivity.getProcessDefinitionId());
    if (runtime != null && !runtime.executableProcess().hasCompensation()) {
      return false;
    }
    final long scopeId = completedActivity.getParentActivityInstanceId();
    final Optional<CompensationSubscriptionRecord> triggeredOpt =
        compensationRepo.findTriggeredByHandlerActivity(completedActivity.getActivityInstanceId());
    if (triggeredOpt.isEmpty()) {
      return false;
    }
    final CompensationSubscriptionRecord sub = triggeredOpt.get();
    final long requestId = activityContext.getRequestId();
    completeSubscription(sub, requestId);

    if (sub.isCancelRollback()) {
      final long transactionId =
          sub.getThrowActivityInstanceId() > 0 ? sub.getThrowActivityInstanceId() : scopeId;
      advanceTransactionCancel(
          scopeId,
          transactionId,
          sub.getProcessInstanceId(),
          sub.getProcessDefinitionId(),
          requestId);
      return true;
    }
    if (sub.isWaitForCompletion() && sub.getThrowActivityInstanceId() > 0) {
      advanceSyncThrow(sub, requestId);
      return true;
    }
    // 异步补偿处理器完成：
    // 1) 顶层流程作用域：若无其余活跃子节点则推进流程实例 COMPLETING，防止主流程先于异步补偿结束导致挂死
    if (scopeId == completedActivity.getProcessInstanceId()) {
      if (!activityInstance.getProcessInstanceChildCount(scopeId)) {
        final ProcessInstanceRecord procRecord = processInstance.getRecord(scopeId);
        if (procRecord != null) {
          procRecord.setEndActivityInstanceId(completedActivity.getActivityInstanceId());
          procRecord.setEndActivityDefinitionKey(completedActivity.getActivityDefinitionKey());
          writer.addCommand(scopeId, ProcessInstanceLifeCycle.COMPLETING, requestId, procRecord);
        }
      }
      return true;
    }
    // 2) 容器作用域：若原容器已完成删行（异步补偿挂到流程根或存活祖先），回溯推进外层收口；若宿主事务处于 CANCEL_ROLLBACK 继续回滚
    final ActivityInstanceRecord parentRecord = activityInstance.getRecord(scopeId);
    if (parentRecord == null) {
      final long processInstanceId = completedActivity.getProcessInstanceId();
      if (!activityInstance.getProcessInstanceChildCount(processInstanceId)) {
        final ProcessInstanceRecord procRecord = processInstance.getRecord(processInstanceId);
        if (procRecord != null) {
          procRecord.setEndActivityInstanceId(completedActivity.getActivityInstanceId());
          procRecord.setEndActivityDefinitionKey(completedActivity.getActivityDefinitionKey());
          writer.addCommand(
              processInstanceId, ProcessInstanceLifeCycle.COMPLETING, requestId, procRecord);
        }
      }
      return true;
    }
    if (parentRecord.getActivityDefinitionType() == BpmnElementType.TRANSACTION
        && parentRecord.getLifeCycle() == ActivityInstanceLifeCycle.COMPLETING_AFTER) {
      advanceTransactionCancel(
          scopeId, scopeId, sub.getProcessInstanceId(), sub.getProcessDefinitionId(), requestId);
      return true;
    }
    if (!activityInstance.haveChildRecord(scopeId)) {
      writer.addCommand(scopeId, ActivityInstanceLifeCycle.COMPLETING, requestId, parentRecord);
    }
    return true;
  }

  /**
   * 显式触发补偿（来自 {@code IntermediateThrowEvent} 或 {@code EndEvent}）。
   *
   * @return {@code true} 表示同步等待已启动（抛出者保持 ACTIVE 等待回调）；{@code false} 表示无需等待（无可补偿项或已投递异步批），抛出者立即进入
   *     {@code COMPLETING}
   */
  public boolean triggerCompensation(
      final ActivityContent throwContext,
      final BpmnCompensation compensation,
      final DirectBuffer variablesBuffer) {
    final long scopeId = resolveCompensationScopeId(throwContext.getValue());
    final String activityRef =
        compensation.hasReferenceActivity()
            ? compensation.getReferencedCompensationActivity().getId()
            : null;
    final long throwId = throwContext.getActivityInstanceId();
    final long requestId = throwContext.getRequestId();

    if (!compensation.isWaitForCompletion()) {
      // 异步补偿（waitForCompletion=false）：仅投递 1 条批命令即返回，抛出节点立即继续
      final Optional<CompensationSubscriptionRecord> any =
          compensationRepo.findNextCreatedInScope(scopeId, activityRef, Long.MAX_VALUE);
      if (any.isPresent()) {
        batchBehavior.createAsyncCompensationBatch(
            throwContext.getProcessInstanceId(),
            scopeId,
            activityRef,
            variablesBuffer,
            throwContext.getTenantIdBuffer(),
            requestId);
      }
      return false;
    }

    // 同步补偿（waitForCompletion=true）：仅弹出并激活栈顶 1 条
    return popAndTriggerNext(
        scopeId, activityRef, throwId, true, false, variablesBuffer, requestId);
  }

  /**
   * 异步批执行器单步推进：从 RocksDB 游标处仅认领并激活 1 条匹配 {@code CREATED} 订阅。
   *
   * @return 若成功认领则返回一个大于 0 的 {@code completionSeq} 供续批；无更多匹配返回 {@code -1L}
   */
  public long triggerNextAsyncStep(
      final long scopeId,
      final String activityRef,
      final long maxCompletionSeqExclusive,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    final Optional<CompensationSubscriptionRecord> nextOpt =
        compensationRepo.findNextCreatedInScope(scopeId, activityRef, maxCompletionSeqExclusive);
    if (nextOpt.isEmpty()) {
      return -1L;
    }
    final CompensationSubscriptionRecord sub = nextOpt.get();
    final long seq = sub.getCompletionSeq();
    if (sub.getHandlerType() == CompensationHandlerType.DEFAULT_SUB_PROCESS) {
      // 异步模式：为子流程/多实例体作用域单独投递异步补偿批，确保其内部全部可补偿子活动被有界逐条触发
      if (compensationRepo
          .findNextCreatedInScope(sub.getCompensableActivityInstanceId(), null, Long.MAX_VALUE)
          .isPresent()) {
        batchBehavior.createAsyncCompensationBatch(
            sub.getProcessInstanceId(),
            sub.getCompensableActivityInstanceId(),
            null,
            variablesBuffer,
            sub.getTenantIdBuffer(),
            requestId);
      }
      completeSubscription(sub, requestId);
      return seq;
    }
    activateSubscription(sub, -1L, false, false, variablesBuffer, requestId);
    return seq;
  }

  /**
   * 事务子流程 Cancel 回滚：在普通活跃子节点全部终止后，同步 LIFO 补偿剩余 {@code CREATED} 订阅，完成后触发 {@code
   * CancelBoundaryEvent}。
   */
  public void startTransactionCancelCompensation(final ActivityContent transactionContext) {
    final long transactionId = transactionContext.getActivityInstanceId();
    advanceTransactionCancel(
        transactionId,
        transactionId,
        transactionContext.getProcessInstanceId(),
        transactionContext.getProcessDefinitionId(),
        transactionContext.getRequestId());
  }

  /** 判断指定活动实例是否为当前作用域内正在执行的补偿处理器（O(1) 走 HANDLER_INDEX，供事务 Cancel 终止批排除）。 */
  public boolean isCompensationHandlerExecution(final long scopeId, final long activityInstanceId) {
    return compensationRepo.findTriggeredByHandlerActivity(activityInstanceId).isPresent();
  }

  /** 根流程终态时若存在未消费补偿订阅，投递有界分批清理批命令。 */
  public void scheduleCleanupIfPresent(final long processInstanceId, final long requestId) {
    if (compensationRepo.hasAnyForProcessInstance(processInstanceId)) {
      batchBehavior.createCompensationCleanupBatch(processInstanceId, requestId);
    }
  }

  /** 有界分批清理执行器单步：每轮最多取消 {@value #CLEANUP_BATCH_LIMIT} 条订阅。 */
  public boolean cleanupNextBatch(final long processInstanceId, final long requestId) {
    final List<CompensationSubscriptionRecord> chunk =
        compensationRepo.listForProcessInstance(processInstanceId, CLEANUP_BATCH_LIMIT);
    if (chunk.isEmpty()) {
      return false;
    }
    for (final CompensationSubscriptionRecord sub : chunk) {
      sub.setState(CompensationSubscriptionLifeCycle.CANCELED);
      writer.addEvent(
          sub.getCompensationSubscriptionId(),
          CompensationSubscriptionLifeCycle.CANCELED,
          requestId,
          sub);
    }
    return chunk.size() >= CLEANUP_BATCH_LIMIT;
  }

  private void advanceSyncThrow(
      final CompensationSubscriptionRecord completedSub, final long requestId) {
    final long throwId = completedSub.getThrowActivityInstanceId();
    final long initialScopeId = completedSub.getScopeActivityInstanceId();
    final ActivityInstanceRecord throwRecord = activityInstance.getRecord(throwId);
    final long targetScopeId =
        throwRecord != null ? resolveCompensationScopeId(throwRecord) : initialScopeId;
    String activityRef = null;
    if (throwRecord != null) {
      final BpmnProcess process =
          bpmnResource.getRuntime(throwRecord.getProcessDefinitionId()).executableProcess();
      final BpmnFlowElement throwElement =
          process.getElementById(throwRecord.getActivityDefinitionKey(), BpmnFlowElement.class);
      if (throwElement
              instanceof
              final com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent ite
          && ite.getCompensation() != null
          && ite.getCompensation().hasReferenceActivity()) {
        activityRef = ite.getCompensation().getReferencedCompensationActivity().getId();
      } else if (throwElement
              instanceof final com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent ee
          && ee.getCompensation() != null
          && ee.getCompensation().hasReferenceActivity()) {
        activityRef = ee.getCompensation().getReferencedCompensationActivity().getId();
      }
    }
    final boolean triggeredMore =
        advanceScopeChain(
            initialScopeId,
            targetScopeId,
            throwId,
            activityRef,
            false,
            completedSub.getVariablesBuffer(),
            requestId);
    if (!triggeredMore && throwRecord != null) {
      writer.addCommand(throwId, ActivityInstanceLifeCycle.COMPLETING, requestId, throwRecord);
    }
  }

  private void advanceTransactionCancel(
      final long initialScopeId,
      final long transactionId,
      final long processInstanceId,
      final long processDefinitionId,
      final long requestId) {
    final boolean triggeredNext =
        advanceScopeChain(
            initialScopeId, transactionId, transactionId, null, true, null, requestId);
    if (triggeredNext) {
      return;
    }
    // 须同时等待事务内先前已由 waitForCompletion=false 启动的在途异步补偿处理器全部收口
    if (compensationRepo.hasInFlightInScope(transactionId)) {
      return;
    }
    final ActivityInstanceRecord txRecord = activityInstance.getRecord(transactionId);
    if (txRecord == null) {
      return;
    }
    final BpmnProcess process = bpmnResource.getRuntime(processDefinitionId).executableProcess();
    final BpmnContainer txElement =
        process.getElementById(txRecord.getActivityDefinitionKey(), BpmnContainer.class);
    final BpmnBoundaryEvent cancelBoundary = findCancelBoundary(txElement);
    if (cancelBoundary != null) {
      // 触发 Cancel 边界事件（中断型），由边界事件终止事务容器并沿边界出边推进
      final ActivityInstanceRecord boundaryRecord = txRecord.copyBase();
      boundaryRecord
          .setActivityInstanceId(writer.nextShardKey(processInstanceId))
          .setParentActivityInstanceId(txRecord.getParentActivityInstanceId())
          .setStartActivityInstanceId(transactionId)
          .setStartActivityDefinitionKey(txRecord.getActivityDefinitionKey())
          .setActivityDefinitionKey(cancelBoundary.getId())
          .setActivityDefinitionName(cancelBoundary.getName())
          .setActivityDefinitionType(cancelBoundary.getElementType())
          .setSequenceCounter(processInstance.getSequenceCounter(processInstanceId));
      writer.addCommand(
          boundaryRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.ACTIVATING,
          requestId,
          boundaryRecord);
      return;
    }
    // 未声明 Cancel 边界事件：补偿结束后事务正常完成
    writer.addCommand(transactionId, ActivityInstanceLifeCycle.COMPLETING, requestId, txRecord);
  }

  /**
   * 沿补偿作用域链逐级向上推进：仅在回到 {@code targetScopeId} 时应用 {@code targetActivityRef} 过滤， 避免过滤条件泄漏进嵌套 {@code
   * DEFAULT_SUB_PROCESS}；通过 {@code HANDLER_INDEX} O(1) 定位已置 {@code TRIGGERED}
   * 的外层子流程包装订阅，不依赖已被删除的已完成子流程活动记录。
   */
  private boolean advanceScopeChain(
      final long startScopeId,
      final long targetScopeId,
      final long throwOrTxId,
      final String targetActivityRef,
      final boolean isCancelRollback,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    long currentScopeId = startScopeId;
    while (true) {
      final String filter = currentScopeId == targetScopeId ? targetActivityRef : null;
      if (popAndTriggerNext(
          currentScopeId,
          filter,
          throwOrTxId,
          true,
          isCancelRollback,
          variablesBuffer,
          requestId)) {
        return true;
      }
      if (currentScopeId == targetScopeId) {
        return false;
      }
      final Optional<CompensationSubscriptionRecord> wrapperOpt =
          compensationRepo.findTriggeredByHandlerActivity(currentScopeId);
      if (wrapperOpt.isEmpty()) {
        return false;
      }
      final CompensationSubscriptionRecord wrapper = wrapperOpt.get();
      final long outerScopeId = wrapper.getScopeActivityInstanceId();
      completeSubscription(wrapper, requestId);
      currentScopeId = outerScopeId;
    }
  }

  /**
   * 解析补偿抛出点的目标作用域：若抛出点位于事件子流程（如 Error/Escalation ESP）内， 按 BPMN 2.0.2 §13.3 向上越过 {@code
   * EVENT_SUB_PROCESS} 定位其外层宿主作用域。
   */
  private long resolveCompensationScopeId(final ActivityInstanceRecord throwRecord) {
    long scopeId = throwRecord.getParentActivityInstanceId();
    while (scopeId != throwRecord.getProcessInstanceId()) {
      final ActivityInstanceRecord parent = activityInstance.getRecord(scopeId);
      if (parent == null
          || parent.getActivityDefinitionType() != BpmnElementType.EVENT_SUB_PROCESS) {
        break;
      }
      scopeId = parent.getParentActivityInstanceId();
    }
    return scopeId;
  }

  private boolean popAndTriggerNext(
      final long scopeId,
      final String activityRef,
      final long throwActivityInstanceId,
      final boolean waitForCompletion,
      final boolean isCancelRollback,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    while (true) {
      final Optional<CompensationSubscriptionRecord> nextOpt =
          compensationRepo.findNextCreatedInScope(scopeId, activityRef, Long.MAX_VALUE);
      if (nextOpt.isEmpty()) {
        return false;
      }
      final CompensationSubscriptionRecord sub = nextOpt.get();
      if (sub.getHandlerType() == CompensationHandlerType.DEFAULT_SUB_PROCESS) {
        // 默认子流程补偿（同步）：先置 TRIGGERED 并登记内层作用域 id 到 HANDLER_INDEX，待内层排空后再结清并回溯外层
        final long innerScopeId = sub.getCompensableActivityInstanceId();
        sub.setThrowActivityInstanceId(throwActivityInstanceId)
            .setCompensationActivityInstanceId(innerScopeId)
            .setWaitForCompletion(waitForCompletion)
            .setCancelRollback(isCancelRollback)
            .setState(CompensationSubscriptionLifeCycle.TRIGGERED);
        if (variablesBuffer != null && variablesBuffer.capacity() > 0) {
          sub.setVariables(variablesBuffer);
        }
        writer.addEvent(
            sub.getCompensationSubscriptionId(),
            CompensationSubscriptionLifeCycle.TRIGGERED,
            requestId,
            sub);
        final boolean startedInner =
            popAndTriggerNext(
                innerScopeId,
                null,
                throwActivityInstanceId,
                waitForCompletion,
                isCancelRollback,
                variablesBuffer,
                requestId);
        if (startedInner) {
          return true;
        }
        completeSubscription(sub, requestId);
        continue;
      }
      activateSubscription(
          sub,
          throwActivityInstanceId,
          waitForCompletion,
          isCancelRollback,
          variablesBuffer,
          requestId);
      return true;
    }
  }

  private void activateSubscription(
      final CompensationSubscriptionRecord sub,
      final long throwActivityInstanceId,
      final boolean waitForCompletion,
      final boolean isCancelRollback,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    final BpmnProcess process =
        bpmnResource.getRuntime(sub.getProcessDefinitionId()).executableProcess();
    final BpmnFlowElement handlerElement =
        process.getElementById(sub.getCompensationHandlerId(), BpmnFlowElement.class);
    final long handlerActivityInstanceId = writer.nextShardKey(sub.getProcessInstanceId());
    final long scopeId = sub.getScopeActivityInstanceId();
    // 原容器（如已完成子流程/多实例体）删行后，将补偿处理器物理 parentActivityInstanceId 挂至存活祖先或流程根，维持树连通
    final long physicalParentId = resolveLivePhysicalParentId(scopeId, sub.getProcessInstanceId());
    final ActivityInstanceRecord handlerRecord =
        new ActivityInstanceRecord()
            .setActivityInstanceId(handlerActivityInstanceId)
            .setProcessInstanceId(sub.getProcessInstanceId())
            .setRootProcessInstanceId(resolveRootProcessInstanceId(sub.getProcessInstanceId()))
            .setProcessDefinitionId(sub.getProcessDefinitionId())
            .setProcessDefinitionKey(sub.getProcessDefinitionKeyBuffer())
            .setTenantId(sub.getTenantIdBuffer())
            .setParentActivityInstanceId(physicalParentId)
            .setStartActivityInstanceId(sub.getCompensableActivityInstanceId())
            .setStartActivityDefinitionKey(sub.getCompensableActivityDefinitionKeyBuffer())
            .setActivityDefinitionKey(handlerElement.getId())
            .setActivityDefinitionName(handlerElement.getName())
            .setActivityDefinitionType(handlerElement.getElementType())
            .setSequenceCounter(processInstance.getSequenceCounter(sub.getProcessInstanceId()))
            .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATING);

    sub.setThrowActivityInstanceId(throwActivityInstanceId)
        .setCompensationActivityInstanceId(handlerActivityInstanceId)
        .setWaitForCompletion(waitForCompletion)
        .setCancelRollback(isCancelRollback)
        .setState(CompensationSubscriptionLifeCycle.TRIGGERED);
    if (variablesBuffer != null && variablesBuffer.capacity() > 0) {
      sub.setVariables(variablesBuffer);
      variableBehavior.variableUpdate(requestId, handlerRecord, variablesBuffer);
    }
    writer.addEvent(
        sub.getCompensationSubscriptionId(),
        CompensationSubscriptionLifeCycle.TRIGGERED,
        requestId,
        sub);
    writer.addCommand(
        handlerActivityInstanceId, ActivityInstanceLifeCycle.ACTIVATING, requestId, handlerRecord);
  }

  private long resolveLivePhysicalParentId(final long scopeId, final long processInstanceId) {
    if (scopeId == processInstanceId) {
      return processInstanceId;
    }
    return activityInstance.getRecord(scopeId) != null ? scopeId : processInstanceId;
  }

  private void completeSubscription(
      final CompensationSubscriptionRecord sub, final long requestId) {
    sub.setState(CompensationSubscriptionLifeCycle.COMPLETED);
    writer.addEvent(
        sub.getCompensationSubscriptionId(),
        CompensationSubscriptionLifeCycle.COMPLETED,
        requestId,
        sub);
  }

  private HandlerResolution resolveHandler(
      final BpmnProcess process, final ActivityInstanceRecord instanceRecord) {
    // 若父级是同 id 的 MULTI_INSTANCE_BODY，须按 BpmnMultiInstanceBody.class 取回（避免
    // BpmnProcess.getElementById 静默解包丢失已迁走的边界事件）
    final long parentId = instanceRecord.getParentActivityInstanceId();
    final BpmnActivity effectiveActivity;
    if (parentId != instanceRecord.getProcessInstanceId()) {
      final ActivityInstanceRecord parentRecord = activityInstance.getRecord(parentId);
      if (parentRecord != null
          && parentRecord.getActivityDefinitionType() == BpmnElementType.MULTI_INSTANCE_BODY
          && parentRecord
              .getActivityDefinitionKey()
              .equals(instanceRecord.getActivityDefinitionKey())) {
        final BpmnMultiInstanceBody miBody =
            process.getElementById(
                instanceRecord.getActivityDefinitionKey(), BpmnMultiInstanceBody.class);
        final HandlerResolution miHandler = findBoundaryHandler(miBody.getBoundaryEvents());
        if (miHandler != null) {
          return miHandler;
        }
        effectiveActivity = miBody.getInnerActivity();
      } else {
        effectiveActivity = lookupActivity(process, instanceRecord.getActivityDefinitionKey());
      }
    } else {
      effectiveActivity = lookupActivity(process, instanceRecord.getActivityDefinitionKey());
    }
    if (effectiveActivity == null
        || effectiveActivity.getElementType() == BpmnElementType.EVENT_SUB_PROCESS) {
      return null;
    }

    // 优先级 1：活动自身挂载的补偿边界处理器
    final HandlerResolution boundaryHandler =
        findBoundaryHandler(effectiveActivity.getBoundaryEvents());
    if (boundaryHandler != null) {
      return boundaryHandler;
    }
    // 优先级 2：嵌入子流程/事务子流程内声明的补偿事件子流程
    if (effectiveActivity instanceof final BpmnContainer container) {
      for (final BpmnContainer esp : container.getEventSubprocesses()) {
        if (!esp.getStartEvents().isEmpty()
            && esp.getStartEvents().getFirst().getEventType() == BpmnEventType.COMPENSATION) {
          return new HandlerResolution(CompensationHandlerType.EVENT_SUB_PROCESS, esp.getId());
        }
      }
      // 优先级 3：无显式补偿处理器但内部存在可补偿子活动 → 默认逆序补偿子活动
      if (compensationRepo
          .findNextCreatedInScope(instanceRecord.getActivityInstanceId(), null, Long.MAX_VALUE)
          .isPresent()) {
        return new HandlerResolution(CompensationHandlerType.DEFAULT_SUB_PROCESS, "");
      }
    }
    return null;
  }

  private static BpmnActivity lookupActivity(final BpmnProcess process, final String key) {
    final BpmnFlowElement flowElement = process.getElementById(key, BpmnFlowElement.class);
    return flowElement instanceof final BpmnActivity activity ? activity : null;
  }

  private static HandlerResolution findBoundaryHandler(final List<BpmnBoundaryEvent> boundaries) {
    if (boundaries == null || boundaries.isEmpty()) {
      return null;
    }
    for (final BpmnBoundaryEvent boundary : boundaries) {
      if (boundary.getEventType() == BpmnEventType.COMPENSATION
          && boundary.getCompensation() != null
          && boundary.getCompensation().getCompensationHandler() != null) {
        final BpmnCompensation comp = boundary.getCompensation();
        return new HandlerResolution(
            CompensationHandlerType.BOUNDARY_HANDLER, comp.getCompensationHandler().getId());
      }
    }
    return null;
  }

  private static BpmnBoundaryEvent findCancelBoundary(final BpmnContainer transactionElement) {
    for (final BpmnBoundaryEvent boundary : transactionElement.getBoundaryEvents()) {
      if (boundary.getEventType() == BpmnEventType.CANCEL) {
        return boundary;
      }
    }
    return null;
  }

  private long resolveRootProcessInstanceId(final long processInstanceId) {
    final ProcessInstanceRecord proc = processInstance.getRecord(processInstanceId);
    return proc != null ? proc.getRootProcessInstanceId() : processInstanceId;
  }

  private record HandlerResolution(CompensationHandlerType handlerType, String handlerId) {}
}
