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

import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Timer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.StarterEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.ImmutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ImmutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.message.ImmutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.ImmutableSignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 流程定义行为：流程定义部署与状态变更语义。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ProcessDefinitionBehavior {
  private static final Logger LOG = LoggerFactory.getLogger(ProcessDefinitionBehavior.class);
  private final LogEventWriter writer;
  private final ImmutableProcessInstanceRepository processInstanceState;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableBatchRepository batch;
  private final ImmutableTimerEventRepository timer;
  private final CatchEventBehavior catchEventBehavior;
  private final ImmutableMessageEventRepository subscriptionMessage;
  private final ImmutableSignalEventRepository signalSubscription;
  private final ImmutableConditionalEventRepository conditionalSubscription;
  private final ImmutableBpmnResourceRepository bpmnResource;

  public ProcessDefinitionBehavior(
      final LogEventWriter writer, final CatchEventBehavior catchEventBehavior) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    processInstanceState = repository.processInstanceRepository();
    activityInstance = repository.instanceRepository();
    subscriptionMessage = repository.messageEventRepository();
    signalSubscription = repository.signalEventRepository();
    conditionalSubscription = repository.conditionalEventRepository();
    bpmnResource = repository.bpmnResourceRepository();
    batch = repository.batchRepository();
    timer = repository.timerEventRepository();
    this.catchEventBehavior = catchEventBehavior;
  }

  public void registerStartEvent(
      final ProcessDefinitionRecord processDefinition, final List<BpmnStartEvent> startEvents) {
    startEvents.forEach(
        v -> {
          if (v.isMultiple()) {
            for (final BpmnCatchEventDefinition def : v.getEventDefinitions()) {
              if (def.isMessage()) {
                registerStartMessageEvent(processDefinition, v, def.getMessage(), def.getIndex());
              } else if (def.isSignal()) {
                registerStartSignalEvent(processDefinition, v, def.getSignal(), def.getIndex());
              } else if (def.isConditional()) {
                registerStartConditionalEvent(
                    processDefinition, v, def.getCondition(), def.getIndex());
              }
            }
          } else if (v.isMessage()) {
            registerStartMessageEvent(processDefinition, v);
          } else if (v.isSignal()) {
            registerStartSignalEvent(processDefinition, v);
          } else if (v.isConditional()) {
            registerStartConditionalEvent(processDefinition, v);
          }
        });
  }

  public void registerStartEvent(final ProcessDefinitionRecord processDefinition) {
    registerStartEvent(true, processDefinition);
  }

  /** 按已部署 {@code starterEvents()} 重新注册消息/信号/条件启动订阅。 */
  public void registerStartEvent(
      final boolean distribute, final ProcessDefinitionRecord processDefinition) {
    for (final StarterEventRecord starterEvent : processDefinition.starterEvents()) {
      if (starterEvent.getType() == StartEventType.MESSAGE) {
        registerStartMessageEvent(distribute, processDefinition, starterEvent);
      } else if (starterEvent.getType() == StartEventType.SIGNAL) {
        registerStartSignalEvent(distribute, processDefinition, starterEvent);
      } else if (starterEvent.getType() == StartEventType.CONDITIONAL) {
        registerStartConditionalEvent(distribute, processDefinition, starterEvent);
      }
    }
  }

  /** 仅当目标流程定义仍为最新版本且处于激活态时恢复其开始订阅（Message/Signal/Timer）。 */
  public void restoreStartEventsIfLatest(
      final boolean distribute, final ProcessDefinitionRecord processDefinition) {
    if (!isStartEventDefinitionActive(
        processDefinition.getProcessDefinitionId(),
        processDefinition.getProcessDefinitionKey(),
        processDefinition.getTenantId())) {
      return;
    }
    cancelRegisterStartEvent(distribute, processDefinition, false);
    final var runtime = bpmnResource.getRuntime(processDefinition.getProcessDefinitionId());
    if (processDefinition.starterEvents().isEmpty() && !distribute && runtime != null) {
      // 兼容初始挂起部署从未填充 starterEvents() 的场景：源分区首次激活时从模型回填并回写 ACTIVATED
      registerStartEvent(processDefinition, runtime.executableProcess().getStartEvents());
      writer.addEvent(
          processDefinition.getProcessDefinitionId(),
          com.anyilanxin.orcheng.protocol.business.record.command.deployment
              .ProcessDefinitionLifeCycle.ACTIVATED,
          -1,
          processDefinition);
    } else {
      registerStartEvent(distribute, processDefinition);
    }
    if (runtime != null) {
      registerStartTimerEvent(processDefinition, runtime.executableProcess().getStartEvents());
    }
  }

  /** 校验目标流程定义存在、未挂起、未删除且为当前最新版本。 */
  public boolean isStartEventDefinitionActive(
      final long processDefinitionId, final String processDefinitionKey, final String tenantId) {
    final ProcessDefinitionRecord latest = bpmnResource.get(processDefinitionKey, tenantId);
    return latest != null
        && latest.getProcessDefinitionId() == processDefinitionId
        && !latest.isSuspension();
  }

  public void cancelRegisterStartEvent(
      final boolean distribute, final ProcessDefinitionRecord processDefinition) {
    cancelRegisterStartEvent(distribute, processDefinition, false);
  }

  /**
   * 取消流程定义关联的开始订阅。
   *
   * @param onlyTargetDefinition {@code true} 时仅取消 {@code processDefinitionId}
   *     匹配的订阅（挂起/删除旧版本不误删活跃新版本）
   */
  public void cancelRegisterStartEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final boolean onlyTargetDefinition) {
    final long targetDefId =
        onlyTargetDefinition ? processDefinition.getProcessDefinitionId() : -1L;
    cancelRegisterStartTimerEvent(processDefinition, targetDefId);
    cancelRegisterStartMessageEvent(distribute, processDefinition, targetDefId);
    cancelRegisterStartSignalEvent(distribute, processDefinition, targetDefId);
    cancelRegisterStartConditionalEvent(distribute, processDefinition, targetDefId);
  }

  // --------------定时开始相关
  public void registerStartTimerEvent(
      final ProcessDefinitionRecord processDefinition, final List<BpmnStartEvent> startEvents) {
    startEvents.forEach(
        v -> {
          if (v.isMultiple()) {
            for (final BpmnCatchEventDefinition def : v.getEventDefinitions()) {
              if (def.isTimer()) {
                registerStartTimerDefinition(
                    processDefinition, v, def.getTimerProperties(), def.getIndex());
              }
            }
          } else if (v.isTimer()) {
            registerStartTimerDefinition(processDefinition, v, v.getTimerProperties(), 0);
          }
        });
  }

  private void registerStartTimerDefinition(
      final ProcessDefinitionRecord processDefinition,
      final BpmnStartEvent startEvent,
      final BpmnCatchEventElement.TimerProperties timerProperties,
      final int eventDefinitionIndex) {
    final Function<ScriptContext, Either<String, Timer>> timerFactory =
        timerProperties.getTimerFactory();
    final Either<String, Timer> apply = timerFactory.apply(Map::of);
    if (apply.isRight()) {
      final Timer timer = apply.get();
      catchEventBehavior.subscribeToTimerEvent(
          timerProperties,
          false,
          -1,
          -1,
          processDefinition.getProcessDefinitionId(),
          processDefinition.getProcessDefinitionKeyBuffer(),
          startEvent.getId(),
          processDefinition.getTenantIdBuffer(),
          timer,
          TimerElementType.PROCESS_START_EVENT,
          eventDefinitionIndex);
    }
  }

  private void cancelRegisterStartTimerEvent(
      final ProcessDefinitionRecord processDefinition, final long targetDefinitionId) {
    final List<com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord>
        toCancel = new ArrayList<>();
    timer.visitorStartTimerByTenantAndProcessDefinitionKey(
        processDefinition.getTenantId(),
        processDefinition.getProcessDefinitionKey(),
        record -> {
          if (targetDefinitionId > 0 && record.getProcessDefinitionId() != targetDefinitionId) {
            return true;
          }
          final var copy =
              new com.anyilanxin.orcheng.protocol.business.impl.record.command.timer
                  .TimerEventRecord();
          copy.setTimerId(record.getTimerId())
              .setProcessDefinitionId(record.getProcessDefinitionId())
              .setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer())
              .setProcessInstanceId(record.getProcessInstanceId())
              .setActivityInstanceId(record.getActivityInstanceId())
              .setActivityDefinitionKey(record.getActivityDefinitionKeyBuffer())
              .setTimerType(record.getTimerTypeBuffer())
              .setTimerContent(record.getTimerContentBuffer())
              .setTimerElementType(record.getTimerElementType())
              .setInterrupting(record.isInterrupting())
              .setDueDate(record.getDueDate())
              .setRepetitions(record.getRepetitions())
              .setStartTime(record.getStartTime())
              .setEndTime(writer.millis())
              .setState(TimerState.CANCELED)
              .setTenantId(record.getTenantIdBuffer())
              .setEventDefinitionIndex(record.getEventDefinitionIndex());
          toCancel.add(copy);
          return true;
        });
    for (final var record : toCancel) {
      final long timerId = record.getTimerId();
      writer.addSideEffect(
          () -> {
            writer.timerChecker().onTimerCanceled(timerId);
            return true;
          });
      writer.addEvent(timerId, TimerLifeCycle.CANCELED, -1, record);
    }
  }

  // --------------消息开始相关
  public void registerStartMessageEvent(
      final ProcessDefinitionRecord processDefinition, final BpmnStartEvent startEvent) {
    registerStartMessageEvent(processDefinition, startEvent, startEvent.getMessage(), 0);
  }

  private void registerStartMessageEvent(
      final ProcessDefinitionRecord processDefinition,
      final BpmnStartEvent startEvent,
      final BpmnMessage message,
      final int eventDefinitionIndex) {
    final String messageName = message == null ? null : message.getMessageName();
    if (messageName != null) {
      // 注册消息
      final long messageSubscriptionId = writer.nextGlobalKey();
      final MessageSubscriptionRecord messageSubscriptionRecord = new MessageSubscriptionRecord();
      messageSubscriptionRecord
          .setMessageName(messageName)
          .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
          .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
          .setActivityDefinitionKey(startEvent.getId())
          .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
          .setTenantId(processDefinition.getTenantIdBuffer())
          .setEventDefinitionIndex(eventDefinitionIndex)
          .setMessageSubscriptionId(messageSubscriptionId);

      processDefinition
          .starterEvents()
          .add()
          .setActivityDefinitionKey(startEvent.getId())
          .setStartEventId(messageSubscriptionId)
          .setType(StartEventType.MESSAGE)
          .setStartEventName(messageName)
          .setEventDefinitionIndex(eventDefinitionIndex);

      writer.addEvent(
          messageSubscriptionId,
          MessageSubscriptionLifeCycle.CREATED,
          -1,
          messageSubscriptionRecord);
    }
  }

  public void registerStartMessageEvent(
      final ProcessDefinitionRecord processDefinition,
      final StarterEventRecord starterEventRecord) {
    registerStartMessageEvent(true, processDefinition, starterEventRecord);
  }

  private void registerStartMessageEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final StarterEventRecord starterEventRecord) {
    final MessageSubscriptionRecord messageSubscriptionRecord = new MessageSubscriptionRecord();
    messageSubscriptionRecord
        .setMessageName(starterEventRecord.getStartEventName())
        .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
        .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
        .setActivityDefinitionKey(starterEventRecord.getActivityDefinitionKeyBuffer())
        .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
        .setTenantId(processDefinition.getTenantIdBuffer())
        .setEventDefinitionIndex(starterEventRecord.getEventDefinitionIndex())
        .setMessageSubscriptionId(starterEventRecord.getStartEventId());
    writer.addEvent(
        starterEventRecord.getStartEventId(),
        distribute
            ? MessageSubscriptionLifeCycle.DISTRIBUTE_CREATED
            : MessageSubscriptionLifeCycle.CREATED,
        -1,
        messageSubscriptionRecord);
  }

  private void cancelRegisterStartMessageEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final long targetDefinitionId) {
    // 先收集拷贝再逐条取消，避免 whileEqualPrefix 迭代期间同步删列族并覆写复用 buffer
    final List<MessageSubscriptionRecord> toCancel = new ArrayList<>();
    subscriptionMessage.visitorStartMessageByTenantAndProcessDefinitionKey(
        processDefinition.getTenantId(),
        processDefinition.getProcessDefinitionKey(),
        record -> {
          if (targetDefinitionId > 0 && record.getProcessDefinitionId() != targetDefinitionId) {
            return true;
          }
          toCancel.add(
              new MessageSubscriptionRecord()
                  .setMessageSubscriptionId(record.getMessageSubscriptionId())
                  .setMessageName(record.getMessageNameBuffer())
                  .setMessageType(record.getMessageType())
                  .setCorrelationKey(record.getCorrelationKeyBuffer())
                  .setInterrupting(record.isInterrupting())
                  .setProcessDefinitionId(record.getProcessDefinitionId())
                  .setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer())
                  .setProcessInstanceId(record.getProcessInstanceId())
                  .setActivityDefinitionKey(record.getActivityDefinitionKeyBuffer())
                  .setActivityInstanceId(record.getActivityInstanceId())
                  .setTenantId(record.getTenantIdBuffer())
                  .setEventDefinitionIndex(record.getEventDefinitionIndex()));
          return true;
        });
    for (final MessageSubscriptionRecord record : toCancel) {
      writer.addEvent(
          record.getMessageSubscriptionId(),
          distribute
              ? MessageSubscriptionLifeCycle.DISTRIBUTE_CANCELED
              : MessageSubscriptionLifeCycle.CANCELED,
          -1,
          record);
    }
  }

  // --------------信号开始相关

  public void registerStartSignalEvent(
      final ProcessDefinitionRecord processDefinition, final BpmnStartEvent startEvent) {
    registerStartSignalEvent(processDefinition, startEvent, startEvent.getSignal(), 0);
  }

  private void registerStartSignalEvent(
      final ProcessDefinitionRecord processDefinition,
      final BpmnStartEvent startEvent,
      final BpmnSignal signal,
      final int eventDefinitionIndex) {
    final String signalName = signal == null ? null : signal.getSignalName();
    if (signalName != null) {
      // 注册消息
      final long signalSubscriptionId = writer.nextGlobalKey();
      final SignalSubscriptionRecord signalSubscriptionRecord = new SignalSubscriptionRecord();
      signalSubscriptionRecord
          .setSignalName(signalName)
          .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
          .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
          .setActivityDefinitionKey(startEvent.getId())
          .setSignalType(SignalSubscriptionType.PROCESS_START_EVENT)
          .setTenantId(processDefinition.getTenantIdBuffer())
          .setEventDefinitionIndex(eventDefinitionIndex)
          .setSignalSubscriptionId(signalSubscriptionId);

      processDefinition
          .starterEvents()
          .add()
          .setActivityDefinitionKey(startEvent.getId())
          .setStartEventId(signalSubscriptionId)
          .setType(StartEventType.SIGNAL)
          .setStartEventName(signalName)
          .setEventDefinitionIndex(eventDefinitionIndex);

      writer.addEvent(
          signalSubscriptionId, SignalSubscriptionLifeCycle.CREATED, -1, signalSubscriptionRecord);
    }
  }

  public void registerStartSignalEvent(
      final ProcessDefinitionRecord processDefinition,
      final StarterEventRecord starterEventRecord) {
    registerStartSignalEvent(true, processDefinition, starterEventRecord);
  }

  private void registerStartSignalEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final StarterEventRecord starterEventRecord) {
    final SignalSubscriptionRecord signalSubscriptionRecord = new SignalSubscriptionRecord();
    signalSubscriptionRecord
        .setSignalName(starterEventRecord.getStartEventName())
        .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
        .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
        .setActivityDefinitionKey(starterEventRecord.getActivityDefinitionKeyBuffer())
        .setSignalType(SignalSubscriptionType.PROCESS_START_EVENT)
        .setTenantId(processDefinition.getTenantIdBuffer())
        .setEventDefinitionIndex(starterEventRecord.getEventDefinitionIndex())
        .setSignalSubscriptionId(starterEventRecord.getStartEventId());
    writer.addEvent(
        starterEventRecord.getStartEventId(),
        distribute
            ? SignalSubscriptionLifeCycle.DISTRIBUTE_CREATED
            : SignalSubscriptionLifeCycle.CREATED,
        -1,
        signalSubscriptionRecord);
  }

  private void cancelRegisterStartSignalEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final long targetDefinitionId) {
    // 先收集拷贝再逐条取消，避免 whileEqualPrefix 迭代期间同步删列族并覆写复用 buffer
    final List<SignalSubscriptionRecord> toCancel = new ArrayList<>();
    signalSubscription.visitorStartSignalByTenantAndProcessDefinitionKey(
        processDefinition.getTenantId(),
        processDefinition.getProcessDefinitionKey(),
        record -> {
          if (targetDefinitionId > 0 && record.getProcessDefinitionId() != targetDefinitionId) {
            return true;
          }
          final SignalSubscriptionRecord copy = new SignalSubscriptionRecord();
          copy.cloneFrom(record);
          toCancel.add(copy);
          return true;
        });
    for (final SignalSubscriptionRecord record : toCancel) {
      writer.addEvent(
          record.getSignalSubscriptionId(),
          distribute
              ? SignalSubscriptionLifeCycle.DISTRIBUTE_CANCELED
              : SignalSubscriptionLifeCycle.CANCELED,
          -1,
          record);
    }
  }

  // --------------条件开始相关
  public void registerStartConditionalEvent(
      final ProcessDefinitionRecord processDefinition, final BpmnStartEvent startEvent) {
    registerStartConditionalEvent(processDefinition, startEvent, startEvent.getCondition(), 0);
  }

  private void registerStartConditionalEvent(
      final ProcessDefinitionRecord processDefinition,
      final BpmnStartEvent startEvent,
      final ScriptExpression condition,
      final int eventDefinitionIndex) {
    if (condition == null || condition.getSourceText() == null) {
      return;
    }
    final String expression = condition.getSourceText();
    final long conditionalSubscriptionId = writer.nextGlobalKey();
    final ConditionalSubscriptionRecord record =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(conditionalSubscriptionId)
            .setSubscriptionType(ConditionalSubscriptionType.PROCESS_START_EVENT)
            .setInterrupting(true)
            .setLastEvaluated(false)
            .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
            .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
            .setActivityDefinitionKey(startEvent.getId())
            .setConditionExpression(expression)
            .setTenantId(processDefinition.getTenantIdBuffer())
            .setEventDefinitionIndex(eventDefinitionIndex);

    processDefinition
        .starterEvents()
        .add()
        .setActivityDefinitionKey(startEvent.getId())
        .setStartEventId(conditionalSubscriptionId)
        .setType(StartEventType.CONDITIONAL)
        .setStartEventName(expression)
        .setEventDefinitionIndex(eventDefinitionIndex);

    writer.addEvent(
        conditionalSubscriptionId, ConditionalSubscriptionLifeCycle.CREATED, -1, record);
  }

  private void registerStartConditionalEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final StarterEventRecord starterEventRecord) {
    final ConditionalSubscriptionRecord record =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(starterEventRecord.getStartEventId())
            .setSubscriptionType(ConditionalSubscriptionType.PROCESS_START_EVENT)
            .setInterrupting(true)
            .setLastEvaluated(false)
            .setProcessDefinitionId(processDefinition.getProcessDefinitionId())
            .setProcessDefinitionKey(processDefinition.getProcessDefinitionKeyBuffer())
            .setActivityDefinitionKey(starterEventRecord.getActivityDefinitionKeyBuffer())
            .setConditionExpression(starterEventRecord.getStartEventNameBuffer())
            .setTenantId(processDefinition.getTenantIdBuffer())
            .setEventDefinitionIndex(starterEventRecord.getEventDefinitionIndex());
    writer.addEvent(
        starterEventRecord.getStartEventId(),
        distribute
            ? ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED
            : ConditionalSubscriptionLifeCycle.CREATED,
        -1,
        record);
  }

  private void cancelRegisterStartConditionalEvent(
      final boolean distribute,
      final ProcessDefinitionRecord processDefinition,
      final long targetDefinitionId) {
    final List<ConditionalSubscriptionRecord> toCancel = new ArrayList<>();
    conditionalSubscription.visitorStartConditionalByTenantAndProcessDefinitionKey(
        processDefinition.getTenantId(),
        processDefinition.getProcessDefinitionKey(),
        record -> {
          if (targetDefinitionId > 0 && record.getProcessDefinitionId() != targetDefinitionId) {
            return true;
          }
          final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
          copy.cloneFrom(record);
          toCancel.add(copy);
          return true;
        });
    for (final ConditionalSubscriptionRecord record : toCancel) {
      writer.addEvent(
          record.getConditionalSubscriptionId(),
          distribute
              ? ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED
              : ConditionalSubscriptionLifeCycle.CANCELED,
          -1,
          record);
    }
  }
}
