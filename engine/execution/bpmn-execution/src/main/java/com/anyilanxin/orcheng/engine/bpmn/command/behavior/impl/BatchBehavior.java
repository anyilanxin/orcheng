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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.BatchBusinessType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.ImmutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.ImmutableUserTaskRepository;
import java.util.Optional;
import java.util.function.LongPredicate;

/**
 * 批量操作行为：批量元素的处理语义。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BatchBehavior {
  private final LogEventWriter writer;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableBatchRepository batch;
  private final ImmutableUserTaskRepository userTask;

  public BatchBehavior(final LogEventWriter writer) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    processInstance = repository.processInstanceRepository();
    activityInstance = repository.instanceRepository();
    batch = repository.batchRepository();
    userTask = repository.userTaskRepository();
  }

  public void createProcessInstanceTerminatedBatch(
      final ProcessInstanceLifeCycle lifeCycle,
      final ProcessInstanceRecord value,
      final long requestId,
      final long operationReference,
      final long batchOperationReference) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(value.getProcessInstanceId()));
    batchRecord.setRequestId(requestId);

    batchRecord.setBatchValueType(ValueType.PROCESS_INSTANCE);
    batchRecord.setBatchLifeCycle(lifeCycle);
    batchRecord.setBatchBusinessId(value.getProcessInstanceId());
    batchRecord.setBatchType(BatchBusinessType.PROCESS_INSTANCE);

    batchRecord.setBatchAfterValueType(ValueType.PROCESS_INSTANCE);
    batchRecord.setBatchAfterLifeCycle(lifeCycle);
    batchRecord.setBatchAfterBusinessId(value.getProcessInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.PROCESS_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(batchOperationReference);
    batchRecord.setBatchAfterOperationReference(operationReference);
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TERMINATE,
        requestId,
        batchRecord);
  }

  public void createActivityTerminatedBatch(
      final ActivityContent activityContext, final ActivityInstanceLifeCycle lifeCycle) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(lifeCycle);
    batchRecord.setBatchBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);

    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(lifeCycle);
    batchRecord.setBatchAfterBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(activityContext.getBatchOperationReference());
    batchRecord.setBatchAfterOperationReference(activityContext.getOperationReferenceKey());
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TERMINATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  /** 中断型事件子流程触发批：按父容器展开终止全部兄弟活动（排除事件子流程自身），全部终止后回调事件子流程 {@code ACTIVATING_AFTER}。 */
  public void createEventSubProcessInterruptBatch(
      final ActivityContent eventSubProcessContext, final boolean parentIsProcessInstance) {
    final long parentId = eventSubProcessContext.getParentActivityInstanceId();
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(eventSubProcessContext.getProcessInstanceId()));
    batchRecord.setRequestId(eventSubProcessContext.getRequestId());

    batchRecord.setBatchValueType(
        parentIsProcessInstance ? ValueType.PROCESS_INSTANCE : ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.TERMINATING);
    batchRecord.setBatchBusinessId(parentId);
    batchRecord.setBatchType(
        parentIsProcessInstance
            ? BatchBusinessType.PROCESS_INSTANCE
            : BatchBusinessType.ACTIVITY_INSTANCE);

    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(ActivityInstanceLifeCycle.ACTIVATING_AFTER);
    batchRecord.setBatchAfterBusinessId(eventSubProcessContext.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(-1);
    batchRecord.setBatchAfterOperationReference(-1);
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TERMINATE,
        eventSubProcessContext.getRequestId(),
        batchRecord);
  }

  /** TerminateEndEvent 终止批：终止当前作用域内其余全部活跃分支（不触发补偿），结束后正常推进流程 COMPLETED 或父容器 COMPLETING。 */
  public void createTerminateScopeBatch(
      final ActivityContent endEventContext, final boolean parentIsProcessInstance) {
    final long parentId = endEventContext.getParentActivityInstanceId();
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(endEventContext.getProcessInstanceId()));
    batchRecord.setRequestId(endEventContext.getRequestId());

    batchRecord.setBatchValueType(
        parentIsProcessInstance ? ValueType.PROCESS_INSTANCE : ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(
        parentIsProcessInstance
            ? ProcessInstanceLifeCycle.COMPLETED
            : ActivityInstanceLifeCycle.COMPLETING);
    batchRecord.setBatchBusinessId(parentId);
    batchRecord.setBatchType(
        parentIsProcessInstance
            ? BatchBusinessType.PROCESS_INSTANCE
            : BatchBusinessType.ACTIVITY_INSTANCE);

    batchRecord.setBatchAfterValueType(
        parentIsProcessInstance ? ValueType.PROCESS_INSTANCE : ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(
        parentIsProcessInstance
            ? ProcessInstanceLifeCycle.COMPLETED
            : ActivityInstanceLifeCycle.COMPLETING);
    batchRecord.setBatchAfterBusinessId(parentId);
    batchRecord.setBatchAfterType(
        parentIsProcessInstance
            ? BatchBusinessType.PROCESS_INSTANCE
            : BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(-1);
    batchRecord.setBatchAfterOperationReference(-1);
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TERMINATE,
        endEventContext.getRequestId(),
        batchRecord);
  }

  /** 是否为中断型事件子流程触发的兄弟活动终止批。 */
  public static boolean isEventSubProcessInterruptBatch(final ProcessInstanceBatchRecord record) {
    return record.getBatchAfterType() == BatchBusinessType.ACTIVITY_INSTANCE
        && record.getBatchAfterLifeCycle() == ActivityInstanceLifeCycle.ACTIVATING_AFTER;
  }

  /** 判断批处理目标父容器下是否仍有未终止子节点（中断型事件子流程批会自动排除事件子流程自身）。 */
  public static boolean hasRemainingChildren(
      final ImmutableActivityInstanceRepository activityInstance,
      final ProcessInstanceBatchRecord record) {
    return hasRemainingChildren(activityInstance, record, null);
  }

  /** 判断批处理目标父容器下是否仍有未终止子节点，支持自定义排除谓词（如事务 Cancel 批排除在途异步补偿处理器）。 */
  public static boolean hasRemainingChildren(
      final ImmutableActivityInstanceRepository activityInstance,
      final ProcessInstanceBatchRecord record,
      final LongPredicate extraExclude) {
    if (!isEventSubProcessInterruptBatch(record) && extraExclude == null) {
      return activityInstance.haveChildRecord(record.getBatchBusinessId());
    }
    final long excludeId =
        isEventSubProcessInterruptBatch(record) ? record.getBatchAfterBusinessId() : -1L;
    return !activityInstance
        .getChildRecord(
            record.getBatchBusinessId(),
            1,
            v -> {
              final long id = v.getActivityInstanceId();
              return id != excludeId && (extraExclude == null || !extraExclude.test(id));
            })
        .isEmpty();
  }

  /** 事务 Cancel 终止批：终止事务内普通活跃子活动（排除在途异步补偿处理器），完成后回调事务 {@code COMPLETING_AFTER} 启动同步 LIFO 补偿。 */
  public void createTransactionCancelBatch(
      final ActivityInstanceRecord transactionRecord, final long requestId) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(transactionRecord.getProcessInstanceId()));
    batchRecord.setRequestId(requestId);
    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.TERMINATING);
    batchRecord.setBatchBusinessId(transactionRecord.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(ActivityInstanceLifeCycle.COMPLETING_AFTER);
    batchRecord.setBatchAfterBusinessId(transactionRecord.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(-1);
    batchRecord.setBatchAfterOperationReference(-1);
    batchRecord.setTenantId(transactionRecord.getTenantIdBuffer());
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TERMINATE,
        requestId,
        batchRecord);
  }

  /** 是否为事务 Cancel 触发的子活动终止批（校对宿主活动类型为 TRANSACTION，避免与多实例提前完成批签名撞车）。 */
  public static boolean isTransactionCancelBatch(
      final ProcessInstanceBatchRecord record,
      final ImmutableActivityInstanceRepository activityInstance) {
    if (record.getBatchValueType() != ValueType.ACTIVITY
        || record.getBatchLifeCycle() != ActivityInstanceLifeCycle.TERMINATING
        || record.getBatchAfterType() != BatchBusinessType.ACTIVITY_INSTANCE
        || record.getBatchAfterLifeCycle() != ActivityInstanceLifeCycle.COMPLETING_AFTER) {
      return false;
    }
    final ActivityInstanceRecord target = activityInstance.getRecord(record.getBatchBusinessId());
    return target != null
        && target.getActivityDefinitionType()
            == com.anyilanxin.orcheng.bpm.common.BpmnElementType.TRANSACTION;
  }

  /** 异步补偿批（{@code waitForCompletion=false}）：携带作用域 id、可选 {@code activityRef} 过滤与载荷，逐条推进防止 OOM。 */
  public void createAsyncCompensationBatch(
      final long processInstanceId,
      final long scopeId,
      final String activityRef,
      final org.agrona.DirectBuffer variablesBuffer,
      final org.agrona.DirectBuffer tenantIdBuffer,
      final long requestId) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(processInstanceId));
    batchRecord.setRequestId(requestId);
    batchRecord.setBatchValueType(ValueType.COMPENSATION_SUBSCRIPTION);
    batchRecord.setBatchLifeCycle(
        com.anyilanxin.orcheng.protocol.business.record.command.compensation
            .CompensationSubscriptionLifeCycle.TRIGGERED);
    batchRecord.setBatchBusinessId(scopeId);
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setCurrentExecutionId(-1L);
    batchRecord.setTenantId(tenantIdBuffer);
    if (activityRef != null && !activityRef.isBlank()) {
      batchRecord.setTargetActivityDefinitionKey(activityRef);
    }
    if (variablesBuffer != null && variablesBuffer.capacity() > 0) {
      batchRecord.setVariables(variablesBuffer);
    }
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_COMPENSATION_ASYNC,
        requestId,
        batchRecord);
  }

  /** 根流程终态残留补偿订阅有界分批清理批。 */
  public void createCompensationCleanupBatch(final long processInstanceId, final long requestId) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(processInstanceId));
    batchRecord.setRequestId(requestId);
    batchRecord.setBatchValueType(ValueType.COMPENSATION_SUBSCRIPTION);
    batchRecord.setBatchLifeCycle(
        com.anyilanxin.orcheng.protocol.business.record.command.compensation
            .CompensationSubscriptionLifeCycle.CANCELED);
    batchRecord.setBatchBusinessId(processInstanceId);
    batchRecord.setBatchType(BatchBusinessType.PROCESS_INSTANCE);
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.CLEANUP_COMPENSATION,
        requestId,
        batchRecord);
  }

  public void createActivityDirectTerminatedBatch(
      final long requestId,
      final ActivityInstanceRecord batchActivityInstanceRecord,
      final ValueLifeCycle batchLifeCycle,
      final ActivityInstanceRecord batchAfterActivityInstanceRecord,
      final ValueLifeCycle batchAfterLifeCycle) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(
        writer.nextShardKey(batchAfterActivityInstanceRecord.getProcessInstanceId()));
    batchRecord.setRequestId(requestId);

    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(batchLifeCycle);
    batchRecord.setBatchBusinessId(batchActivityInstanceRecord.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);

    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(batchAfterLifeCycle);
    batchRecord.setBatchAfterBusinessId(batchAfterActivityInstanceRecord.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(-1);
    batchRecord.setBatchAfterOperationReference(-1);
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_DIRECT_TERMINATE,
        requestId,
        batchRecord);
  }

  /**
   * 并行多实例创建批：body 激活求值后挂载，执行器每轮创建一个子实例并自排（游标=已创建数， 名单快照与计数在 body 变量），被 maxBatch
   * 自然分段。创建类批无完成回调（batchAfter 不设置），耗尽即 BATCH_COMPLETED 终态。
   */
  public void createMiCreateBatch(final ActivityContent activityContext) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    batchRecord.setBatchBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setCurrentExecutionId(0);

    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_MI_CREATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  /**
   * 临时子流程激活批：激活集合求值后挂载（名单快照在 inner 容器实例保留变量），执行器每轮创建一个子活动并自排（游标=已创建数），被 maxBatch
   * 自然分段。创建类批无完成回调（batchAfter 不设置），耗尽即 BATCH_COMPLETED 终态。
   */
  public void createAdHocActivateBatch(final ActivityContent activityContext) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.ACTIVATED);
    batchRecord.setBatchBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setCurrentExecutionId(0);

    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_ADHOC_CREATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  /** 并行加签创建批：前/后加签并行展开挂载（名单载体按相位：BEFORE=父任务行名单、AFTER=活动实例变量）， 执行器每轮创建一个加签任务并自排，无 batchAfter。 */
  public void createTaskCreateBatch(final ActivityContent activityContext) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.ACTIVITY);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.UPDATING);
    batchRecord.setBatchBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.USER_TASK);
    batchRecord.setCurrentExecutionId(0);

    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TASK_CREATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  /**
   * 加签整组终止批：活动终止时名下在途任务（原任务+加签任务）逐个终止（游标=已处理 taskId， 终态任务删行天然过滤），batchAfter 回活动 TERMINATED
   * 续终止链（外层引用透传，流程取消等外层批继续闭环）。
   */
  public void createTaskTerminateBatch(final ActivityContent activityContext) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.USER_TASK);
    batchRecord.setBatchLifeCycle(ActivityInstanceLifeCycle.TERMINATING);
    batchRecord.setBatchBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchType(BatchBusinessType.USER_TASK);
    batchRecord.setCurrentExecutionId(-1);

    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(ActivityInstanceLifeCycle.TERMINATED);
    batchRecord.setBatchAfterBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(activityContext.getBatchOperationReference());
    batchRecord.setBatchAfterOperationReference(activityContext.getOperationReferenceKey());
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_TASK_TERMINATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  public void createProcessInstanceDirectTerminatedBatch(
      final ActivityContent activityContext,
      final long callProcessInstanceId,
      final ActivityInstanceLifeCycle batchAfterLifeCycle) {
    final ProcessInstanceBatchRecord batchRecord = new ProcessInstanceBatchRecord();
    batchRecord.setBatchId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    batchRecord.setRequestId(activityContext.getRequestId());

    batchRecord.setBatchValueType(ValueType.PROCESS_INSTANCE);
    batchRecord.setBatchLifeCycle(ProcessInstanceLifeCycle.TERMINATING);
    batchRecord.setBatchBusinessId(callProcessInstanceId);
    batchRecord.setBatchType(BatchBusinessType.PROCESS_INSTANCE);

    batchRecord.setBatchAfterValueType(ValueType.ACTIVITY);
    batchRecord.setBatchAfterLifeCycle(batchAfterLifeCycle);
    batchRecord.setBatchAfterBusinessId(activityContext.getActivityInstanceId());
    batchRecord.setBatchAfterType(BatchBusinessType.ACTIVITY_INSTANCE);
    batchRecord.setBatchAfterBatchOperationReference(activityContext.getBatchOperationReference());
    batchRecord.setBatchAfterOperationReference(activityContext.getOperationReferenceKey());
    writer.addCommand(
        batchRecord.getBatchId(),
        ProcessInstanceBatchState.ACTIVATE_DIRECT_TERMINATE,
        activityContext.getRequestId(),
        batchRecord);
  }

  public void handleTerminatedBatchReference(final ActivityContent activityContext) {
    final Optional<ProcessInstanceBatchRecord> query =
        batch.query(activityContext.getBatchOperationReference());
    query.ifPresent(
        batchRecord ->
            writer.addCommand(
                batchRecord.getBatchId(),
                ProcessInstanceBatchState.BATCH_COMPLETE,
                batchRecord.getRequestId(),
                batchRecord));
  }

  public void handleTerminatedBatchReference(final long batchOperationReference) {
    final Optional<ProcessInstanceBatchRecord> query = batch.query(batchOperationReference);
    query.ifPresent(
        batchRecord ->
            writer.addCommand(
                batchRecord.getBatchId(),
                ProcessInstanceBatchState.BATCH_COMPLETE,
                batchRecord.getRequestId(),
                batchRecord));
  }

  @SuppressWarnings("rawtypes")
  public UnifiedRecordValue getBatchAfterRecord(final ProcessInstanceBatchRecord record) {
    final UnifiedRecordValue value;
    final BatchBusinessType correlationType = record.getBatchAfterType();
    if (correlationType == BatchBusinessType.ACTIVITY_INSTANCE) {
      value = activityInstance.getRecord(record.getBatchAfterBusinessId());
    } else if (correlationType == BatchBusinessType.USER_TASK) {
      value = userTask.getRecord(record.getBatchAfterBusinessId());
    } else {
      value = processInstance.getRecord(record.getBatchAfterBusinessId());
    }
    return value;
  }
}
