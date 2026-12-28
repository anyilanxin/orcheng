/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Timer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.*;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.message.ImmutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.ImmutableSignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 捕获事件行为：消息/信号/定时捕获的订阅与触发语义。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class CatchEventBehavior {
  private static final Logger LOG = LoggerFactory.getLogger(CatchEventBehavior.class);
  private final TimerDueDateChecker dueDateChecker;
  private final LogEventWriter writer;
  private final TimerEventRecord timerRecord;
  private final VariableBehavior variableBehavior;
  private final ImmutableTimerEventRepository timer;
  private final JobBehavior jobBehavior;
  private final ImmutableMessageEventRepository subscriptionMessage;
  private final ImmutableSignalEventRepository signalSubscription;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final ImmutableProcessInstanceRepository processInstance;
  private final SignalDistributeCorrelateRecord correlateSignalRecord;
  private final MessageDistributeCorrelateRecord correlateMessageRecord;

  public CatchEventBehavior(
      final LogEventWriter writer,
      final VariableBehavior variableBehavior,
      final TimerDueDateChecker dueDateChecker,
      final JobBehavior jobBehavior) {
    this.dueDateChecker = dueDateChecker;
    this.writer = writer;
    timerRecord = new TimerEventRecord();
    this.variableBehavior = variableBehavior;
    final ImmutableBusinessRepository repository = writer.getRepository();
    timer = repository.timerEventRepository();
    this.jobBehavior = jobBehavior;
    correlateSignalRecord = new SignalDistributeCorrelateRecord();
    correlateMessageRecord = new MessageDistributeCorrelateRecord();
    subscriptionMessage = repository.messageEventRepository();
    signalSubscription = repository.signalEventRepository();
    bpmnResource = repository.bpmnResourceRepository();
    processInstance = repository.processInstanceRepository();
  }

  public Either<String, Boolean> handleThrowEvent(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    if (element.isMessageThrowEvent()) {
      final BpmnJobProperties jobWorkerProperties = element.getJobProperties();
      if (jobWorkerProperties != null) {
        return jobBehavior
            .createActivityJob(jobWorkerProperties, activityContext)
            .fold(Either::left, v -> Either.right(false));
      } else {
        return publishMessage(element.getMessagePublishProperties(), activityContext);
      }
    } else if (element.isSignalThrowEvent()) {
      return throwSignal(element.getSignal(), activityContext);
    }
    return Either.right(true);
  }

  /**
   * 发布型消息抛出公共路径（IntermediateThrowEvent / SendTask / EndEvent 共享）。
   *
   * <p>严格 BPMN 2.0.2 §10.4.2：仅将节点自身局部输入变量（{@code getDirectVariable}，即 {@code inputMappings}
   * 产物）作为抛出载荷，不泄露其他作用域变量。
   */
  public Either<String, Boolean> publishMessage(
      final BpmnIntermediateThrowEvent.MessagePublishProperties messagePublishProperties,
      final ActivityContent activityContext) {
    final String messageName;
    if (messagePublishProperties.getMessageName() == null) {
      final Either<String, String> result =
          messagePublishProperties
              .getMessageNameExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (result.isLeft()) {
        LOG.error(
            "Throw event message name expression failed for activity {}: {}",
            activityContext.getActivityInstanceId(),
            result.getLeft());
        return Either.left(result.getLeft());
      }
      messageName = result.get();
    } else {
      messageName = messagePublishProperties.getMessageName();
    }
    if (messageName == null || messageName.isBlank()) {
      LOG.error(
          "Throw event message name is blank for activity {}",
          activityContext.getActivityInstanceId());
      return Either.left("Throw event message name must not be blank");
    }
    final ScriptExpression correlationKeyExpression =
        messagePublishProperties.getCorrelationKeyExpression();
    final Either<String, String> result =
        correlationKeyExpression.evaluateString(variableBehavior.scriptContext(activityContext));
    if (result.isLeft()) {
      LOG.error(
          "Throw event correlation key expression failed for activity {}: {}",
          activityContext.getActivityInstanceId(),
          result.getLeft());
      return Either.left(result.getLeft());
    }
    final String correlationKey = result.get();
    correlateMessageRecord.reset();
    correlateMessageRecord
        .setCorrelationKey(correlationKey)
        .setDistributeMessageSubscriptionId(
            writer.nextShardKey(activityContext.getProcessInstanceId()))
        .setMessageName(messageName)
        .setTenantId(activityContext.getTenantIdBuffer());
    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    if (localVariables != null && !localVariables.isEmpty()) {
      correlateMessageRecord.setVariables(wrapArray(convertToMsgPack(localVariables)));
    }
    writer.addCommand(
        correlateMessageRecord.getDistributeMessageSubscriptionId(),
        MessageDistributeCorrelateLifeCycle.CREATE,
        activityContext.getRequestId(),
        correlateMessageRecord);
    return Either.right(true);
  }

  /**
   * 信号抛出公共路径（IntermediateThrowEvent / EndEvent 共享）。
   *
   * <p>严格 BPMN 2.0.2 §10.4.2：仅将节点自身局部输入变量（{@code getDirectVariable}，即 {@code inputMappings}
   * 产物）作为抛出载荷，不泄露其他作用域变量。
   */
  public Either<String, Boolean> throwSignal(
      final BpmnSignal signal, final ActivityContent activityContext) {
    final String signalName;
    if (signal.getSignalName() == null) {
      final Either<String, String> result =
          signal
              .getSignalNameExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (result.isLeft()) {
        LOG.error(
            "Throw event signal name expression failed for activity {}: {}",
            activityContext.getActivityInstanceId(),
            result.getLeft());
        return Either.left(result.getLeft());
      }
      signalName = result.get();
    } else {
      signalName = signal.getSignalName();
    }
    if (signalName == null || signalName.isBlank()) {
      LOG.error(
          "Throw event signal name is blank for activity {}",
          activityContext.getActivityInstanceId());
      return Either.left("Throw event signal name must not be blank");
    }
    correlateSignalRecord.reset();
    correlateSignalRecord
        .setSignalName(signalName)
        .setDistributeSignalSubscriptionId(
            writer.nextShardKey(activityContext.getProcessInstanceId()))
        .setTenantId(activityContext.getTenantIdBuffer());
    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    if (localVariables != null && !localVariables.isEmpty()) {
      correlateSignalRecord.setVariables(wrapArray(convertToMsgPack(localVariables)));
    }
    writer.addCommand(
        correlateSignalRecord.getDistributeSignalSubscriptionId(),
        SignalDistributeCorrelateLifeCycle.CREATE,
        activityContext.getRequestId(),
        correlateSignalRecord);
    return Either.right(true);
  }

  /**
   * 订阅中间捕获事件（定时/消息/信号）。
   *
   * @return Right(true)-已建立订阅；Right(false)-无需订阅；Left-订阅表达式计算失败
   */
  public Either<String, Boolean> subscribeCatchEvent(
      final BpmnCatchEventElement element, final ActivityContent activityContext) {
    return subscribeCatchEvent(
        element, activityContext, activityContext.getActivityDefinitionKey());
  }

  /**
   * 订阅捕获事件，允许指定订阅归属的 {@code activityDefinitionKey}（事件网关场景传候选捕获事件 id，{@code activityInstanceId}
   * 仍归属网关实例）。
   */
  public Either<String, Boolean> subscribeCatchEvent(
      final BpmnCatchEventElement element,
      final ActivityContent activityContext,
      final String subscriptionActivityDefinitionKey) {
    if (element.isTimer()) {
      final BpmnCatchEventElement.TimerProperties timerProperties = element.getTimerProperties();
      final Function<ScriptContext, Either<String, Timer>> timerFactory =
          timerProperties.getTimerFactory();
      final Either<String, Timer> apply =
          timerFactory.apply(variableBehavior.scriptContext(activityContext));
      if (apply.isLeft()) {
        return Either.left("Catch event timer factory failed: " + apply.getLeft());
      }

      subscribeToTimerEvent(
          timerProperties,
          element.isInterrupting(),
          activityContext.getActivityInstanceId(),
          activityContext.getProcessInstanceId(),
          activityContext.getProcessDefinitionId(),
          activityContext.getProcessDefinitionKeyBuffer(),
          subscriptionActivityDefinitionKey,
          activityContext.getTenantIdBuffer(),
          apply.get(),
          TimerElementType.ACTIVITY);
      return Either.right(true);
    } else if (element.isMessage()) {
      return subscribeMessageEvent(
          element.getMessage(), activityContext, subscriptionActivityDefinitionKey);
    } else if (element.isSignal()) {
      return subscribeSignalEvent(
          element.getSignal(), activityContext, subscriptionActivityDefinitionKey);
    }
    return Either.right(true);
  }

  /** 订阅消息（IntermediateCatchEvent / ReceiveTask 共享）。 */
  public Either<String, Boolean> subscribeMessageEvent(
      final BpmnMessage message, final ActivityContent activityContext) {
    return subscribeMessageEvent(
        message, activityContext, activityContext.getActivityDefinitionKey());
  }

  public Either<String, Boolean> subscribeMessageEvent(
      final BpmnMessage message,
      final ActivityContent activityContext,
      final String subscriptionActivityDefinitionKey) {
    final String messageName;
    if (message.getMessageName() == null) {
      final Either<String, String> result =
          message
              .getMessageNameExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (result.isLeft()) {
        return Either.left("Catch event message name expression failed: " + result.getLeft());
      }
      messageName = result.get();
    } else {
      messageName = message.getMessageName();
    }
    if (messageName == null || messageName.isBlank()) {
      return Either.left("Catch event message name must not be blank");
    }
    final ScriptExpression correlationKeyExpression = message.getCorrelationKeyExpression();
    final Either<String, String> result =
        correlationKeyExpression.evaluateString(variableBehavior.scriptContext(activityContext));
    if (result.isLeft()) {
      return Either.left("Catch event correlation key expression failed: " + result.getLeft());
    }
    final String correlationKey = result.get();
    if (correlationKey == null
        || correlationKey.isBlank()
        || MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY.equals(correlationKey)) {
      return Either.left("Catch event correlation key must not be blank or default collector key");
    }
    final MessageSubscriptionRecord messageSubscriptionRecord = new MessageSubscriptionRecord();
    messageSubscriptionRecord
        .setMessageName(messageName)
        .setProcessDefinitionId(activityContext.getProcessDefinitionId())
        .setProcessInstanceId(activityContext.getProcessInstanceId())
        .setProcessDefinitionKey(activityContext.getProcessDefinitionKeyBuffer())
        .setActivityInstanceId(activityContext.getActivityInstanceId())
        .setActivityDefinitionKey(subscriptionActivityDefinitionKey)
        .setCorrelationKey(correlationKey)
        .setInterrupting(true)
        .setMessageType(MessageSubscriptionType.ACTIVITY)
        .setTenantId(activityContext.getTenantIdBuffer())
        .setMessageSubscriptionId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    writer.addEvent(
        messageSubscriptionRecord.getMessageSubscriptionId(),
        MessageSubscriptionLifeCycle.CREATED,
        activityContext.getRequestId(),
        messageSubscriptionRecord);
    return Either.right(true);
  }

  /** 订阅信号（IntermediateCatchEvent / EventBasedGateway 共享）。 */
  public Either<String, Boolean> subscribeSignalEvent(
      final BpmnSignal signal,
      final ActivityContent activityContext,
      final String subscriptionActivityDefinitionKey) {
    final String signalName;
    if (signal.getSignalName() == null) {
      final Either<String, String> result =
          signal
              .getSignalNameExpression()
              .evaluateString(variableBehavior.scriptContext(activityContext));
      if (result.isLeft()) {
        return Either.left("Catch event signal name expression failed: " + result.getLeft());
      }
      signalName = result.get();
    } else {
      signalName = signal.getSignalName();
    }
    if (signalName == null || signalName.isBlank()) {
      return Either.left("Catch event signal name must not be blank");
    }
    final SignalSubscriptionRecord signalSubscriptionRecord = new SignalSubscriptionRecord();
    signalSubscriptionRecord
        .setSignalName(signalName)
        .setProcessDefinitionId(activityContext.getProcessDefinitionId())
        .setProcessInstanceId(activityContext.getProcessInstanceId())
        .setProcessDefinitionKey(activityContext.getProcessDefinitionKeyBuffer())
        .setActivityInstanceId(activityContext.getActivityInstanceId())
        .setActivityDefinitionKey(subscriptionActivityDefinitionKey)
        .setInterrupting(true)
        .setSignalType(SignalSubscriptionType.ACTIVITY)
        .setTenantId(activityContext.getTenantIdBuffer())
        .setSignalSubscriptionId(writer.nextShardKey(activityContext.getProcessInstanceId()));
    writer.addEvent(
        signalSubscriptionRecord.getSignalSubscriptionId(),
        SignalSubscriptionLifeCycle.CREATED,
        activityContext.getRequestId(),
        signalSubscriptionRecord);
    return Either.right(true);
  }

  /**
   * 事件网关胜出分支推进（Timer / Message / Signal 三触发源共享）。
   *
   * <p>调用前胜出订阅必须已同步从 RocksDB 删除（{@code TRIGGERED}/{@code CORRELATED}）；本方法取消网关其余未命中分支订阅、
   * 创建胜出中间捕获事件实例并按方案 A 将载荷写入其局部作用域，随后驱动网关完成。
   */
  public void completeEventBasedGatewayBranch(
      final ActivityInstanceRecord gatewayRecord,
      final String winningCatchEventId,
      final DirectBuffer variablesBuffer,
      final long requestId) {
    unsubscribeEvent(new ActivityContent(gatewayRecord, requestId));

    final ProcessDefinitionRuntime processDefinition =
        bpmnResource.getRuntime(gatewayRecord.getProcessDefinitionId());
    final BpmnCatchEventElement winningEvent =
        processDefinition
            .executableProcess()
            .getElementById(winningCatchEventId, BpmnCatchEventElement.class);

    final ActivityInstanceRecord catchEventRecord = gatewayRecord.copyBase();
    catchEventRecord.setStartActivityDefinitionKey(gatewayRecord.getActivityDefinitionKey());
    catchEventRecord.setStartActivityInstanceId(gatewayRecord.getActivityInstanceId());
    catchEventRecord.setActivityInstanceId(
        writer.nextShardKey(gatewayRecord.getProcessInstanceId()));
    catchEventRecord.setActivityDefinitionKey(winningEvent.getId());
    catchEventRecord.setActivityDefinitionName(winningEvent.getName());
    catchEventRecord.setActivityDefinitionType(winningEvent.getElementType());
    catchEventRecord.setParentActivityInstanceId(gatewayRecord.getParentActivityInstanceId());
    catchEventRecord.setSequenceCounter(
        processInstance.getSequenceCounter(catchEventRecord.getProcessInstanceId()));

    if (variablesBuffer != null) {
      variableBehavior.variableUpdate(requestId, catchEventRecord, variablesBuffer);
    }

    writer.addCommand(
        catchEventRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        requestId,
        catchEventRecord);
    writer.addCommand(
        gatewayRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.COMPLETING,
        requestId,
        gatewayRecord);
  }

  public void unsubscribeEvent(final ActivityContent activityContext) {
    // 先收集拷贝再逐条取消，避免在 whileEqualPrefix 迭代期间同步删列族并覆写复用 buffer
    final List<TimerEventRecord> timers = new ArrayList<>();
    timer.visitorActivityTimerByActivityInstanceId(
        activityContext.getActivityInstanceId(),
        record -> {
          timers.add(copyTimer(record));
          return true;
        });
    for (final TimerEventRecord record : timers) {
      final long timerId = record.getTimerId();
      record.setState(TimerState.CANCELED);
      record.setEndTime(writer.millis());
      writer.addSideEffect(
          () -> {
            dueDateChecker.onTimerCanceled(timerId);
            return true;
          });
      writer.addEvent(timerId, TimerLifeCycle.CANCELED, -1, record);
    }

    final List<MessageSubscriptionRecord> messages = new ArrayList<>();
    subscriptionMessage.visitorActivityMessageByActivityInstanceId(
        activityContext.getActivityInstanceId(),
        record -> {
          messages.add(copyMessage(record));
          return true;
        });
    for (final MessageSubscriptionRecord record : messages) {
      writer.addEvent(
          record.getMessageSubscriptionId(),
          MessageSubscriptionLifeCycle.CANCELED,
          activityContext.getRequestId(),
          record);
    }

    final List<SignalSubscriptionRecord> signals = new ArrayList<>();
    signalSubscription.visitorActivitySignalByActivityInstanceId(
        activityContext.getActivityInstanceId(),
        record -> {
          final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
          copy.cloneFrom(record);
          signals.add(copy);
          return true;
        });
    for (final SignalSubscriptionRecord record : signals) {
      writer.addEvent(
          record.getSignalSubscriptionId(), SignalSubscriptionLifeCycle.CANCELED, -1, record);
    }
  }

  private static TimerEventRecord copyTimer(final TimerEventRecord src) {
    return new TimerEventRecord()
        .setTimerId(src.getTimerId())
        .setProcessDefinitionId(src.getProcessDefinitionId())
        .setProcessDefinitionKey(src.getProcessDefinitionKeyBuffer())
        .setProcessInstanceId(src.getProcessInstanceId())
        .setActivityInstanceId(src.getActivityInstanceId())
        .setActivityDefinitionKey(src.getActivityDefinitionKeyBuffer())
        .setTimerType(src.getTimerTypeBuffer())
        .setTimerContent(src.getTimerContentBuffer())
        .setTimerElementType(src.getTimerElementType())
        .setInterrupting(src.isInterrupting())
        .setDueDate(src.getDueDate())
        .setRepetitions(src.getRepetitions())
        .setStartTime(src.getStartTime())
        .setEndTime(src.getEndTime())
        .setState(src.getState())
        .setTenantId(src.getTenantIdBuffer());
  }

  private static MessageSubscriptionRecord copyMessage(final MessageSubscriptionRecord src) {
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
        .setTenantId(src.getTenantIdBuffer());
  }

  public Either<String, Boolean> subscribeBoundaryEvent(
      final List<BpmnBoundaryEvent> boundaryEvents, final ActivityContent activityContext) {
    if (boundaryEvents == null || boundaryEvents.isEmpty()) {
      return Either.right(true);
    }
    final ScriptContext scriptContext = variableBehavior.scriptContext(activityContext);
    final List<Runnable> emitters = new ArrayList<>(boundaryEvents.size());
    for (final BpmnBoundaryEvent boundaryEvent : boundaryEvents) {
      if (boundaryEvent.isTimer()) {
        final BpmnCatchEventElement.TimerProperties timerProperties =
            boundaryEvent.getTimerProperties();
        final Either<String, Timer> apply = timerProperties.getTimerFactory().apply(scriptContext);
        if (apply.isLeft()) {
          LOG.error(
              "Boundary event timer factory failed for activity {}: {}",
              activityContext.getActivityInstanceId(),
              apply.getLeft());
          return Either.left(apply.getLeft());
        }
        final Timer evaluatedTimer = apply.get();
        emitters.add(
            () ->
                subscribeToTimerEvent(
                    timerProperties,
                    boundaryEvent.isInterrupting(),
                    activityContext.getActivityInstanceId(),
                    activityContext.getProcessInstanceId(),
                    activityContext.getProcessDefinitionId(),
                    activityContext.getProcessDefinitionKeyBuffer(),
                    boundaryEvent.getId(),
                    activityContext.getTenantIdBuffer(),
                    evaluatedTimer,
                    TimerElementType.BOUNDARY_EVENT));
      } else if (boundaryEvent.isMessage()) {
        final BpmnMessage message = boundaryEvent.getMessage();
        final String messageName;
        if (message.getMessageName() == null) {
          final Either<String, String> result =
              message.getMessageNameExpression().evaluateString(scriptContext);
          if (result.isLeft()) {
            LOG.error(
                "Boundary event message name expression failed for activity {}: {}",
                activityContext.getActivityInstanceId(),
                result.getLeft());
            return Either.left(result.getLeft());
          }
          messageName = result.get();
        } else {
          messageName = message.getMessageName();
        }
        if (messageName == null || messageName.isBlank()) {
          LOG.error(
              "Boundary event message name is blank for activity {}",
              activityContext.getActivityInstanceId());
          return Either.left("Boundary event message name must not be blank");
        }
        final Either<String, String> result =
            message.getCorrelationKeyExpression().evaluateString(scriptContext);
        if (result.isLeft()) {
          LOG.error(
              "Boundary event correlation key expression failed for activity {}: {}",
              activityContext.getActivityInstanceId(),
              result.getLeft());
          return Either.left(result.getLeft());
        }
        final String correlationKey = result.get();
        if (correlationKey == null
            || correlationKey.isBlank()
            || MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY.equals(correlationKey)) {
          LOG.error(
              "Boundary event correlation key is blank/default for activity {}",
              activityContext.getActivityInstanceId());
          return Either.left(
              "Boundary event correlation key must not be blank or default collector key");
        }
        emitters.add(
            () -> {
              final MessageSubscriptionRecord messageSubscriptionRecord =
                  new MessageSubscriptionRecord();
              messageSubscriptionRecord
                  .setMessageName(messageName)
                  .setProcessDefinitionId(activityContext.getProcessDefinitionId())
                  .setProcessDefinitionKey(activityContext.getProcessDefinitionKeyBuffer())
                  .setProcessInstanceId(activityContext.getProcessInstanceId())
                  .setActivityInstanceId(activityContext.getActivityInstanceId())
                  .setCorrelationKey(correlationKey)
                  .setInterrupting(boundaryEvent.isInterrupting())
                  .setActivityDefinitionKey(boundaryEvent.getId())
                  .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
                  .setTenantId(activityContext.getTenantIdBuffer())
                  .setMessageSubscriptionId(
                      writer.nextShardKey(activityContext.getProcessInstanceId()));
              writer.addEvent(
                  messageSubscriptionRecord.getMessageSubscriptionId(),
                  MessageSubscriptionLifeCycle.CREATED,
                  activityContext.getRequestId(),
                  messageSubscriptionRecord);
            });
      } else if (boundaryEvent.isSignal()) {
        final BpmnSignal signal = boundaryEvent.getSignal();
        final String signalName;
        if (signal.getSignalName() == null) {
          final Either<String, String> result =
              signal.getSignalNameExpression().evaluateString(scriptContext);
          if (result.isLeft()) {
            LOG.error(
                "Boundary event signal name expression failed for activity {}: {}",
                activityContext.getActivityInstanceId(),
                result.getLeft());
            return Either.left(result.getLeft());
          }
          signalName = result.get();
        } else {
          signalName = signal.getSignalName();
        }
        if (signalName == null || signalName.isBlank()) {
          LOG.error(
              "Boundary event signal name is blank for activity {}",
              activityContext.getActivityInstanceId());
          return Either.left("Boundary event signal name must not be blank");
        }
        emitters.add(
            () -> {
              final SignalSubscriptionRecord signalSubscriptionRecord =
                  new SignalSubscriptionRecord();
              signalSubscriptionRecord
                  .setSignalName(signalName)
                  .setInterrupting(boundaryEvent.isInterrupting())
                  .setProcessDefinitionId(activityContext.getProcessDefinitionId())
                  .setProcessDefinitionKey(activityContext.getProcessDefinitionKeyBuffer())
                  .setProcessInstanceId(activityContext.getProcessInstanceId())
                  .setActivityInstanceId(activityContext.getActivityInstanceId())
                  .setActivityDefinitionKey(boundaryEvent.getId())
                  .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
                  .setTenantId(activityContext.getTenantIdBuffer())
                  .setSignalSubscriptionId(
                      writer.nextShardKey(activityContext.getProcessInstanceId()));
              writer.addEvent(
                  signalSubscriptionRecord.getSignalSubscriptionId(),
                  SignalSubscriptionLifeCycle.CREATED,
                  activityContext.getRequestId(),
                  signalSubscriptionRecord);
            });
      }
    }
    for (final Runnable emitter : emitters) {
      emitter.run();
    }
    return Either.right(true);
  }

  /**
   * 订阅容器（流程或嵌入子流程或外层事件子流程）挂载的全部 Message / Signal 事件子流程启动事件。
   *
   * <p>全部动态表达式先求值校验，任一失败返回 {@code Left} 且不发射任何订阅；订阅的 {@code activityInstanceId} 归属父容器作用域，{@code
   * activityDefinitionKey} 为事件子流程开始事件 id。
   */
  public Either<String, Boolean> subscribeEventSubProcesses(
      final BpmnContainer container, final ActivityContent parentContext) {
    final List<BpmnContainer> eventSubprocesses = container.getEventSubprocesses();
    if (eventSubprocesses == null || eventSubprocesses.isEmpty()) {
      return Either.right(true);
    }
    final ScriptContext scriptContext = variableBehavior.scriptContext(parentContext);
    final List<Runnable> emitters = new ArrayList<>(eventSubprocesses.size());
    for (final BpmnContainer eventSubProcess : eventSubprocesses) {
      final List<BpmnStartEvent> startEvents = eventSubProcess.getStartEvents();
      if (startEvents == null || startEvents.isEmpty()) {
        return Either.left("Event subprocess '" + eventSubProcess.getId() + "' has no start event");
      }
      final BpmnStartEvent startEvent = startEvents.getFirst();
      if (startEvent.isMessage()) {
        final BpmnMessage message = startEvent.getMessage();
        final String messageName;
        if (message.getMessageName() == null) {
          final Either<String, String> result =
              message.getMessageNameExpression().evaluateString(scriptContext);
          if (result.isLeft()) {
            LOG.error(
                "Event subprocess message name expression failed for container {}: {}",
                parentContext.getActivityInstanceId(),
                result.getLeft());
            return Either.left(result.getLeft());
          }
          messageName = result.get();
        } else {
          messageName = message.getMessageName();
        }
        if (messageName == null || messageName.isBlank()) {
          return Either.left("Event subprocess message name must not be blank");
        }
        final Either<String, String> result =
            message.getCorrelationKeyExpression().evaluateString(scriptContext);
        if (result.isLeft()) {
          LOG.error(
              "Event subprocess correlation key expression failed for container {}: {}",
              parentContext.getActivityInstanceId(),
              result.getLeft());
          return Either.left(result.getLeft());
        }
        final String correlationKey = result.get();
        if (correlationKey == null
            || correlationKey.isBlank()
            || MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY.equals(correlationKey)) {
          return Either.left(
              "Event subprocess correlation key must not be blank or default collector key");
        }
        emitters.add(
            () -> {
              final MessageSubscriptionRecord record = new MessageSubscriptionRecord();
              record
                  .setMessageName(messageName)
                  .setProcessDefinitionId(parentContext.getProcessDefinitionId())
                  .setProcessDefinitionKey(parentContext.getProcessDefinitionKeyBuffer())
                  .setProcessInstanceId(parentContext.getProcessInstanceId())
                  .setActivityInstanceId(parentContext.getActivityInstanceId())
                  .setCorrelationKey(correlationKey)
                  .setInterrupting(startEvent.isInterrupting())
                  .setActivityDefinitionKey(startEvent.getId())
                  .setMessageType(MessageSubscriptionType.EVENT_SUB_PROCESS)
                  .setTenantId(parentContext.getTenantIdBuffer())
                  .setMessageSubscriptionId(
                      writer.nextShardKey(parentContext.getProcessInstanceId()));
              writer.addEvent(
                  record.getMessageSubscriptionId(),
                  MessageSubscriptionLifeCycle.CREATED,
                  parentContext.getRequestId(),
                  record);
            });
      } else if (startEvent.isSignal()) {
        final BpmnSignal signal = startEvent.getSignal();
        final String signalName;
        if (signal.getSignalName() == null) {
          final Either<String, String> result =
              signal.getSignalNameExpression().evaluateString(scriptContext);
          if (result.isLeft()) {
            LOG.error(
                "Event subprocess signal name expression failed for container {}: {}",
                parentContext.getActivityInstanceId(),
                result.getLeft());
            return Either.left(result.getLeft());
          }
          signalName = result.get();
        } else {
          signalName = signal.getSignalName();
        }
        if (signalName == null || signalName.isBlank()) {
          return Either.left("Event subprocess signal name must not be blank");
        }
        emitters.add(
            () -> {
              final SignalSubscriptionRecord record = new SignalSubscriptionRecord();
              record
                  .setSignalName(signalName)
                  .setInterrupting(startEvent.isInterrupting())
                  .setProcessDefinitionId(parentContext.getProcessDefinitionId())
                  .setProcessDefinitionKey(parentContext.getProcessDefinitionKeyBuffer())
                  .setProcessInstanceId(parentContext.getProcessInstanceId())
                  .setActivityInstanceId(parentContext.getActivityInstanceId())
                  .setActivityDefinitionKey(startEvent.getId())
                  .setSignalType(SignalSubscriptionType.EVENT_SUB_PROCESS)
                  .setTenantId(parentContext.getTenantIdBuffer())
                  .setSignalSubscriptionId(
                      writer.nextShardKey(parentContext.getProcessInstanceId()));
              writer.addEvent(
                  record.getSignalSubscriptionId(),
                  SignalSubscriptionLifeCycle.CREATED,
                  parentContext.getRequestId(),
                  record);
            });
      }
    }
    for (final Runnable emitter : emitters) {
      emitter.run();
    }
    return Either.right(true);
  }

  /**
   * 仅卸载指定父容器下全部 {@code EVENT_SUB_PROCESS} 类型的 Message / Signal 订阅（保留同父容器上的边界事件订阅）。
   *
   * <p>用于中断型事件子流程触发或流程实例完成/终止收口。
   */
  public void unsubscribeEventSubProcesses(
      final long parentActivityInstanceId, final long requestId) {
    final List<MessageSubscriptionRecord> messages = new ArrayList<>();
    subscriptionMessage.visitorActivityMessageByActivityInstanceId(
        parentActivityInstanceId,
        record -> {
          if (record.getMessageType() == MessageSubscriptionType.EVENT_SUB_PROCESS) {
            messages.add(copyMessage(record));
          }
          return true;
        });
    for (final MessageSubscriptionRecord record : messages) {
      writer.addEvent(
          record.getMessageSubscriptionId(),
          MessageSubscriptionLifeCycle.CANCELED,
          requestId,
          record);
    }

    final List<SignalSubscriptionRecord> signals = new ArrayList<>();
    signalSubscription.visitorActivitySignalByActivityInstanceId(
        parentActivityInstanceId,
        record -> {
          if (record.getSignalType() == SignalSubscriptionType.EVENT_SUB_PROCESS) {
            final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
            copy.cloneFrom(record);
            signals.add(copy);
          }
          return true;
        });
    for (final SignalSubscriptionRecord record : signals) {
      writer.addEvent(
          record.getSignalSubscriptionId(),
          SignalSubscriptionLifeCycle.CANCELED,
          requestId,
          record);
    }
  }

  public void subscribeToTimerEvent(
      final BpmnCatchEventElement.TimerProperties timerProperties,
      final boolean interrupting,
      final long activityInstanceId,
      final long processInstanceId,
      final long processDefinitionId,
      final DirectBuffer processDefinitionKey,
      final String activityDefinitionKey,
      final DirectBuffer tenantId,
      final Timer timer,
      final TimerElementType timerElementType) {
    final long dueDate = timer.getDueDate(writer.millis());
    timerRecord.reset();
    final long timerId =
        processInstanceId > 0 ? writer.nextShardKey(processInstanceId) : writer.nextShardKey();
    timerRecord
        .setRepetitions(timer.getRepetitions())
        .setDueDate(dueDate)
        .setInterrupting(interrupting)
        .setStartTime(writer.millis())
        .setState(TimerState.CREATED)
        .setTimerContent(timer.getContent())
        .setTimerElementType(timerElementType)
        .setActivityInstanceId(activityInstanceId)
        .setProcessInstanceId(processInstanceId)
        .setProcessDefinitionId(processDefinitionId)
        .setProcessDefinitionKey(processDefinitionKey)
        .setTimerType(timerProperties.getTimerType().name())
        .setActivityDefinitionKey(activityDefinitionKey)
        .setTimerId(timerId)
        .setTenantId(tenantId);
    writer.addSideEffect(
        () -> {
          // timerChecker 通过 onRecovered 实现重启恢复，因此 TimerCreatedApplier 中无需再入堆
          dueDateChecker.onTimerCreated(timerId, dueDate);
          return true;
        });
    writer.addEvent(timerId, TimerLifeCycle.CREATED, -1, timerRecord);
  }
}
