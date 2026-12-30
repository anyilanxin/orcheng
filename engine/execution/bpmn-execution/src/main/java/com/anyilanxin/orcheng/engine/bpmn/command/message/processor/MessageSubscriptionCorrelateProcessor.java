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
package com.anyilanxin.orcheng.engine.bpmn.command.message.processor;

import static com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnContainer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeSerialProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.ImmutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * 消息订阅关联命令处理器：消息到达后触发匹配订阅。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class MessageSubscriptionCorrelateProcessor
    extends LogEventDistributeSerialProcessor<MessageDistributeCorrelateRecord> {
  private final LogEventWriter writer;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final VariableBehavior variableBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final ProcessDefinitionBehavior processDefinitionBehavior;
  protected final ImmutableMessageEventRepository subscriptionMessage;
  protected final ImmutableActivityInstanceRepository activityInstance;
  protected final ImmutableProcessInstanceRepository processInstance;

  public MessageSubscriptionCorrelateProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    final Behavior behavior = writer.behavior();
    variableBehavior = behavior.variableBehavior();
    catchEventBehavior = behavior.catchEvent();
    processDefinitionBehavior = behavior.processDefinitionBehavior();
    bpmnResource = repository.bpmnResourceRepository();
    subscriptionMessage = repository.messageEventRepository();
    activityInstance = repository.instanceRepository();
    processInstance = repository.processInstanceRepository();
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return MessageDistributeCorrelateLifeCycle.CREATE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return MessageDistributeCorrelateLifeCycle.CORRELATE_DISTRIBUTE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeAckConfirmLifeCycle() {
    return MessageDistributeCorrelateLifeCycle.CORRELATE_CONFIRM;
  }

  @Override
  public ValueLifeCycle processRecordDistributeCompleteConfirmLifeCycle() {
    return MessageDistributeCorrelateLifeCycle.CORRELATE_COMPLETE_CONFIRM;
  }

  @Override
  public void processRecordNew(final BusinessLogRecord<MessageDistributeCorrelateRecord> record) {
    final MessageDistributeCorrelateRecord value = record.getValue();
    writer.addEvent(
        value.getDistributeMessageSubscriptionId(),
        MessageDistributeCorrelateLifeCycle.CREATED,
        record.getRequestId(),
        value);
    if (isStartMessageCorrelationKey(value.getCorrelationKey())) {
      if (value.getProcessInstanceId() > 0 || !writer.timerChecker().isStartTimerGateOpen()) {
        value.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            value.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.FAILED,
            record.getRequestId(),
            value);
        return;
      }
      final List<MessageSubscriptionRecord> startSubscriptions = new ArrayList<>();
      subscriptionMessage.visitorStartMessage(
          value.getMessageName(),
          value.getTenantId(),
          sub -> {
            startSubscriptions.add(copySubscription(sub));
            return true;
          });
      if (startSubscriptions.isEmpty()) {
        value.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            value.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.FAILED,
            record.getRequestId(),
            value);
        return;
      }
      MessageSubscriptionRecord firstMatched = null;
      for (final MessageSubscriptionRecord sub : startSubscriptions) {
        sub.setVariables(value.getVariablesBuffer());
        if (processMessage(sub, record.getRequestId()) > 0 && firstMatched == null) {
          firstMatched = sub;
        }
      }
      if (firstMatched == null) {
        value.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            value.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.FAILED,
            record.getRequestId(),
            value);
        return;
      }
      value.setSubscriptionRecord(firstMatched);
      value.setLifeCycle(MessageDistributeCorrelateLifeCycle.CORRELATED);
      writer.addEvent(
          value.getDistributeMessageSubscriptionId(),
          MessageDistributeCorrelateLifeCycle.CORRELATED,
          record.getRequestId(),
          value);
      return;
    }

    final long filterProcessInstanceId = value.getProcessInstanceId();
    final MessageSubscriptionRecord matched = correlateLocalActivity(value, record.getRequestId());
    if (matched == null) {
      // 指定 processInstanceId 且本分区持有该实例时直接收口，不再扫其他分区
      if (filterProcessInstanceId > 0
          && processInstance.getRecord(filterProcessInstanceId) != null) {
        value.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            value.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.FAILED,
            record.getRequestId(),
            value);
        return;
      }
      distributeSerialBehavior.addDistributeSerial(
          this,
          value.getDistributeMessageSubscriptionId(),
          true,
          true,
          record.getRequestId(),
          value);
      return;
    }
    value.setSubscriptionRecord(matched);
    value.setLifeCycle(MessageDistributeCorrelateLifeCycle.CORRELATED);
    writer.addEvent(
        value.getDistributeMessageSubscriptionId(),
        MessageDistributeCorrelateLifeCycle.CORRELATED,
        record.getRequestId(),
        value);
  }

  @Override
  public void processRecordDistribute(
      final BusinessLogRecord<MessageDistributeCorrelateRecord> record) {
    final MessageDistributeCorrelateRecord value = record.getValue();
    final long operationReference = record.getOperationReferenceKey();
    if (operationReference > 0) {
      final Optional<MessageDistributeCorrelateRecord> existing =
          subscriptionMessage.queryCorrelate(operationReference);
      if (existing.isPresent()) {
        // UDP 丢 ACK 触发重投：按 distributeId 幂等回放 ACK，严禁重复触发远端非中断订阅
        final MessageDistributeCorrelateRecord prev = existing.get();
        if (prev.getLifeCycle() == MessageDistributeCorrelateLifeCycle.CORRELATED
            && prev.getSubscriptionRecord() != null) {
          distributeSerialBehavior.distributeSerialOkAck(this, record, prev);
        } else {
          distributeSerialBehavior.distributeSerialFailAck(this, record);
        }
        return;
      }
    }
    final MessageSubscriptionRecord matched = correlateLocalActivity(value, record.getRequestId());
    if (matched == null) {
      if (operationReference > 0) {
        // 幂等标记按 distributeId(D) 落盘，且不存完整 variables 载荷避免远端无界存储膨胀
        final MessageDistributeCorrelateRecord marker = copyWithoutVariables(value);
        marker.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            operationReference,
            MessageDistributeCorrelateLifeCycle.CREATED,
            record.getRequestId(),
            marker);
      }
      // ack 没有关联
      distributeSerialBehavior.distributeSerialFailAck(this, record);
      return;
    }
    // ack 关联
    value.setSubscriptionRecord(matched);
    if (operationReference > 0) {
      // 幂等标记按 distributeId(D) 落盘，保留 value 内源分区原键 M 且剔除 variables 载荷防无界膨胀
      final MessageDistributeCorrelateRecord marker = copyWithoutVariables(value);
      marker.setLifeCycle(MessageDistributeCorrelateLifeCycle.CORRELATED);
      writer.addEvent(
          operationReference,
          MessageDistributeCorrelateLifeCycle.CREATED,
          record.getRequestId(),
          marker);
    }
    distributeSerialBehavior.distributeSerialOkAck(this, record, value);
  }

  private static MessageDistributeCorrelateRecord copyWithoutVariables(
      final MessageDistributeCorrelateRecord src) {
    final MessageDistributeCorrelateRecord copy =
        new MessageDistributeCorrelateRecord()
            .setDistributeMessageSubscriptionId(src.getDistributeMessageSubscriptionId())
            .setMessageName(src.getMessageNameBuffer())
            .setCorrelationKey(src.getCorrelationKeyBuffer())
            .setProcessInstanceId(src.getProcessInstanceId())
            .setTenantId(src.getTenantIdBuffer())
            .setLifeCycle(src.getLifeCycle());
    if (src.getSubscriptionRecord() instanceof final MessageSubscriptionRecord subRecord) {
      final MessageSubscriptionRecord subCopy = copySubscription(subRecord);
      subCopy.setVariables(new org.agrona.concurrent.UnsafeBuffer(new byte[0]));
      copy.setSubscriptionRecord(subCopy);
    }
    return copy;
  }

  private MessageSubscriptionRecord correlateLocalActivity(
      final MessageDistributeCorrelateRecord value, final long requestId) {
    while (true) {
      final MessageSubscriptionRecord candidate =
          subscriptionMessage.correlationMessage(
              value.getMessageName(),
              value.getCorrelationKey(),
              value.getTenantId(),
              value.getProcessInstanceId());
      if (candidate == null) {
        return null;
      }
      final MessageSubscriptionRecord copy = copySubscription(candidate);
      copy.setVariables(value.getVariablesBuffer());
      if (processMessage(copy, requestId) > 0) {
        return copy;
      }
      // 命中陈旧/终态订阅时 processMessage 已同步发射 CANCELED 删除该条订阅，继续检索其余候选
    }
  }

  @Override
  public void processRecordDistributeAckConfirm(
      final BusinessLogRecord<MessageDistributeCorrelateRecord> record) {
    final MessageDistributeCorrelateRecord value = record.getValue();
    value.setLifeCycle(MessageDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED);
    writer.addEvent(
        record.getKey(),
        MessageDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED,
        record.getRequestId(),
        value);
    ackConfirmToDistributeComplete(record);
  }

  @Override
  public void processRecordDistributeCompleteConfirm(
      final BusinessLogRecord<MessageDistributeCorrelateRecord> record) {
    final Optional<MessageDistributeCorrelateRecord> messageDistributeCorrelateRecord =
        subscriptionMessage.queryCorrelate(record.getKey());
    if (messageDistributeCorrelateRecord.isPresent()) {
      final MessageDistributeCorrelateRecord correlateRecord =
          messageDistributeCorrelateRecord.get();
      if (correlateRecord.getLifeCycle() == MessageDistributeCorrelateLifeCycle.CORRELATE_CONFIRMED
          && correlateRecord.getSubscriptionRecord() != null) {
        correlateRecord.setLifeCycle(MessageDistributeCorrelateLifeCycle.CORRELATED);
        writer.addEvent(
            correlateRecord.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.CORRELATED,
            record.getRequestId(),
            correlateRecord);
      } else {
        // BPMN 2.0.2 §13.3.3：携带非空 correlationKey 未命中活跃接收者时严禁回落启动新实例
        correlateRecord.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
        writer.addEvent(
            correlateRecord.getDistributeMessageSubscriptionId(),
            MessageDistributeCorrelateLifeCycle.FAILED,
            record.getRequestId(),
            correlateRecord);
      }
    } else {
      final MessageDistributeCorrelateRecord value = record.getValue();
      value.setLifeCycle(MessageDistributeCorrelateLifeCycle.FAILED);
      writer.addEvent(
          value.getDistributeMessageSubscriptionId(),
          MessageDistributeCorrelateLifeCycle.FAILED,
          record.getRequestId(),
          value);
    }
  }

  private long processMessage(final MessageSubscriptionRecord value, final long requestId) {
    final MessageSubscriptionType messageType = value.getMessageType();
    final long processInstanceId;
    if (messageType == MessageSubscriptionType.PROCESS_START_EVENT) {
      if (!processDefinitionBehavior.isStartEventDefinitionActive(
          value.getProcessDefinitionId(), value.getProcessDefinitionKey(), value.getTenantId())) {
        writer.addEvent(
            value.getMessageSubscriptionId(),
            MessageSubscriptionLifeCycle.CANCELED,
            requestId,
            value);
        return -1L;
      }
      processInstanceId = writer.nextShardKey();
      value.setCorrelationProcessInstanceId(processInstanceId);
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
    } else if (messageType == MessageSubscriptionType.EVENT_SUB_PROCESS) {
      processInstanceId = value.getProcessInstanceId();
      final long parentId = value.getActivityInstanceId();
      final ActivityInstanceRecord espRecord;
      if (parentId == processInstanceId) {
        final ProcessInstanceRecord piRecord = processInstance.getRecord(parentId);
        if (isProcessUnavailable(piRecord)) {
          writer.addEvent(
              value.getMessageSubscriptionId(),
              MessageSubscriptionLifeCycle.CANCELED,
              requestId,
              value);
          return -1L;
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
              value.getMessageSubscriptionId(),
              MessageSubscriptionLifeCycle.CANCELED,
              requestId,
              value);
          return -1L;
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
      value.setCorrelationProcessInstanceId(processInstanceId);
      value.setCorrelationActivityInstanceId(espRecord.getActivityInstanceId());
      if (value.isInterrupting()) {
        // 先同步删除胜出订阅并立即卸载同父容器下全部兄弟事件子流程订阅，避免后续消息竞态双触发
        writer.addEvent(
            value.getMessageSubscriptionId(),
            MessageSubscriptionLifeCycle.CORRELATED,
            requestId,
            value);
        catchEventBehavior.unsubscribeEventSubProcesses(parentId, requestId);
      }
      // 非中断型事件子流程保留订阅，支持并发多次触发
      return processInstanceId;
    } else {
      final ActivityInstanceRecord instanceRecord =
          activityInstance.getRecord(value.getActivityInstanceId());
      if (isActivityUnavailable(instanceRecord)) {
        writer.addEvent(
            value.getMessageSubscriptionId(),
            MessageSubscriptionLifeCycle.CANCELED,
            requestId,
            value);
        return -1L;
      }
      processInstanceId = value.getProcessInstanceId();
      value.setCorrelationProcessInstanceId(processInstanceId);
      value.setCorrelationActivityInstanceId(instanceRecord.getActivityInstanceId());
      if (messageType == MessageSubscriptionType.ACTIVITY) {
        if (instanceRecord.getActivityDefinitionType() == BpmnElementType.EVENT_BASED_GATEWAY) {
          // 先发射 CORRELATED 同步删除胜出订阅，再取消网关其余分支订阅，避免误取消胜出分支
          writer.addEvent(
              value.getMessageSubscriptionId(),
              MessageSubscriptionLifeCycle.CORRELATED,
              requestId,
              value);
          catchEventBehavior.completeEventBasedGatewayBranch(
              instanceRecord,
              value.getActivityDefinitionKey(),
              value.getVariablesBuffer(),
              requestId);
          return processInstanceId;
        }
        // 严格 BPMN 2.0.2 §10.4.2：载荷仅写入事件自身局部作用域（合并更新并校验保留前缀）
        variableBehavior.variableUpdate(requestId, instanceRecord, value.getVariablesBuffer());
        writer.addCommand(
            instanceRecord.getActivityInstanceId(),
            ActivityInstanceLifeCycle.COMPLETING,
            requestId,
            instanceRecord);
      } else if (messageType == MessageSubscriptionType.BOUNDARY_EVENT) {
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
        value.setCorrelationActivityInstanceId(newActivityInstanceRecord.getActivityInstanceId());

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
          return processInstanceId;
        }
      } else {
        throw new IllegalStateException("Unsupported message subscription type: " + messageType);
      }
    }
    writer.addEvent(
        value.getMessageSubscriptionId(),
        MessageSubscriptionLifeCycle.CORRELATED,
        requestId,
        value);
    return processInstanceId;
  }

  private static boolean isStartMessageCorrelationKey(final String correlationKey) {
    return correlationKey == null
        || correlationKey.isEmpty()
        || DEFAULT_COLLECTOR_KEY.equals(correlationKey);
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

  private static MessageSubscriptionRecord copySubscription(final MessageSubscriptionRecord src) {
    return new MessageSubscriptionRecord()
        .setMessageSubscriptionId(src.getMessageSubscriptionId())
        .setMessageName(src.getMessageNameBuffer())
        .setMessageType(src.getMessageType())
        .setCorrelationKey(src.getCorrelationKeyBuffer())
        .setInterrupting(src.isInterrupting())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setActivityInstanceId(src.getActivityInstanceId())
        .setCorrelationActivityInstanceId(src.getCorrelationActivityInstanceId())
        .setCorrelationProcessInstanceId(src.getCorrelationProcessInstanceId())
        .setVariables(src.getVariablesBuffer())
        .setTenantId(src.getTenantIdBuffer())
        .setEventDefinitionIndex(src.getEventDefinitionIndex());
  }

  @Override
  public ValueType valueType() {
    return ValueType.MESSAGE_DISTRIBUTE_CORRELATE;
  }
}
