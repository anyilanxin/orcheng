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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Timer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.*;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.ConditionalSubscriptionHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.PreparedSubscription;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionContext.SubscriptionTarget;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.EventSubscriptionSpec;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.MessageSubscriptionHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.SignalSubscriptionHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription.TimerSubscriptionHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ImmutableConditionalEventRepository;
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
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 捕获事件行为：消息/信号/定时/条件订阅与退订协调器。
 *
 * <p>具体事件类型的预求值与发射逻辑已委托 {@link EventSubscriptionHandler} 策略集；单定义与非并行 {@code Multiple}
 * 共用两阶段预检模板（全量表达式求值校验 → 原子落事件）。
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
  private final ImmutableConditionalEventRepository conditionalSubscription;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final ImmutableProcessInstanceRepository processInstance;
  private final SignalDistributeCorrelateRecord correlateSignalRecord;
  private final MessageDistributeCorrelateRecord correlateMessageRecord;
  private final List<EventSubscriptionHandler> subscriptionHandlers;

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
    conditionalSubscription = repository.conditionalEventRepository();
    bpmnResource = repository.bpmnResourceRepository();
    processInstance = repository.processInstanceRepository();
    subscriptionHandlers =
        List.of(
            new TimerSubscriptionHandler(this::subscribeToTimerEvent),
            new MessageSubscriptionHandler(writer),
            new SignalSubscriptionHandler(writer),
            new ConditionalSubscriptionHandler(
                writer,
                (owner, ctx) ->
                    triggerBoundaryEvent(
                        owner.getValue(),
                        (BpmnBoundaryEvent) ctx.catchEvent(),
                        owner.getRequestId()),
                this::triggerEventSubProcess));
  }

  public Either<String, Boolean> handleThrowEvent(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    if (element.isMultipleThrowEvent()) {
      return handleMultipleThrowEvent(element, activityContext);
    }
    if (element.isMessageThrowEvent()) {
      final BpmnJobProperties jobWorkerProperties = element.getJobProperties();
      if (jobWorkerProperties != null) {
        return jobBehavior
            .createActivityJob(jobWorkerProperties, activityContext)
            .fold(Either::left, _ -> Either.right(false));
      } else {
        return publishMessage(element.getMessagePublishProperties(), activityContext);
      }
    } else if (element.isSignalThrowEvent()) {
      return throwSignal(element.getSignal(), activityContext);
    }
    return Either.right(true);
  }

  /**
   * 多重中间抛出事件（ALL 语义，纯同步扇出，两阶段原子执行）：
   *
   * <p>第一阶段预求值并校验全部子定义的动态表达式（Message 名称/关联键、Signal 名称），任一失败立即返回 {@code Left} 且零部分事件发出；
   * 第二阶段共享节点局部输入变量（{@code getDirectVariable}），按声明顺序逐条发出全部消息/信号。
   */
  public Either<String, Boolean> handleMultipleThrowEvent(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    final ScriptContext scriptContext = variableBehavior.scriptContext(activityContext);
    final List<BpmnThrowEventDefinition> definitions = element.getThrowDefinitions();
    final List<java.util.function.Consumer<DirectBuffer>> emitters =
        new ArrayList<>(definitions.size());

    for (final BpmnThrowEventDefinition definition : definitions) {
      if (definition.isMessage()) {
        final BpmnIntermediateThrowEvent.MessagePublishProperties props =
            definition.getMessagePublishProperties();
        final String messageName;
        if (props.getMessageName() == null) {
          final Either<String, String> nameResult =
              props.getMessageNameExpression().evaluateString(scriptContext);
          if (nameResult.isLeft()) {
            return Either.left(nameResult.getLeft());
          }
          messageName = nameResult.get();
        } else {
          messageName = props.getMessageName();
        }
        if (messageName == null || messageName.isBlank()) {
          return Either.left("Throw event message name must not be blank");
        }
        final Either<String, String> keyResult =
            props.getCorrelationKeyExpression().evaluateString(scriptContext);
        if (keyResult.isLeft()) {
          return Either.left(keyResult.getLeft());
        }
        final String correlationKey = keyResult.get();
        if (correlationKey == null || correlationKey.isBlank()) {
          return Either.left("Throw event correlation key must not be blank");
        }
        emitters.add(payloadBuffer -> {
          correlateMessageRecord.reset();
          correlateMessageRecord
              .setCorrelationKey(correlationKey)
              .setDistributeMessageSubscriptionId(
                  writer.nextShardKey(activityContext.getProcessInstanceId()))
              .setMessageName(messageName)
              .setTenantId(activityContext.getTenantIdBuffer());
          if (payloadBuffer != null) {
            correlateMessageRecord.setVariables(payloadBuffer);
          }
          writer.addCommand(
              correlateMessageRecord.getDistributeMessageSubscriptionId(),
              MessageDistributeCorrelateLifeCycle.CREATE,
              activityContext.getRequestId(),
              correlateMessageRecord);
        });
      } else if (definition.isSignal()) {
        final BpmnSignal signal = definition.getSignal();
        final String signalName;
        if (signal.getSignalName() == null) {
          final Either<String, String> sigResult =
              signal.getSignalNameExpression().evaluateString(scriptContext);
          if (sigResult.isLeft()) {
            return Either.left(sigResult.getLeft());
          }
          signalName = sigResult.get();
        } else {
          signalName = signal.getSignalName();
        }
        if (signalName == null || signalName.isBlank()) {
          return Either.left("Throw event signal name must not be blank");
        }
        emitters.add(payloadBuffer -> {
          correlateSignalRecord.reset();
          correlateSignalRecord
              .setSignalName(signalName)
              .setDistributeSignalSubscriptionId(
                  writer.nextShardKey(activityContext.getProcessInstanceId()))
              .setTenantId(activityContext.getTenantIdBuffer());
          if (payloadBuffer != null) {
            correlateSignalRecord.setVariables(payloadBuffer);
          }
          writer.addCommand(
              correlateSignalRecord.getDistributeSignalSubscriptionId(),
              SignalDistributeCorrelateLifeCycle.CREATE,
              activityContext.getRequestId(),
              correlateSignalRecord);
        });
      } else {
        return Either.left(
            "Unsupported event definition in multiple intermediate throw event: "
                + definition.getEventType());
      }
    }

    final Map<String, Object> localVariables = variableBehavior.getDirectVariable(activityContext);
    final DirectBuffer payloadBuffer =
        localVariables != null && !localVariables.isEmpty()
            ? wrapArray(convertToMsgPack(localVariables))
            : null;
    for (final java.util.function.Consumer<DirectBuffer> emitter : emitters) {
      emitter.accept(payloadBuffer);
    }
    return Either.right(true);
  }

  /**
   * 发布型消息抛出公共路径（IntermediateThrowEvent / SendTask / EndEvent 共享）。
   *
   * <p>严格 BPMN 2.0.2 §10.4.2：仅将节点自身局部输入变量（{@code getDirectVariable}）作为抛出载荷。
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
      return Either.left("Throw event message name must not be blank");
    }
    final Either<String, String> result =
        messagePublishProperties
            .getCorrelationKeyExpression()
            .evaluateString(variableBehavior.scriptContext(activityContext));
    if (result.isLeft()) {
      return Either.left(result.getLeft());
    }
    correlateMessageRecord.reset();
    correlateMessageRecord
        .setCorrelationKey(result.get())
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
   * <p>严格 BPMN 2.0.2 §10.4.2：仅将节点自身局部输入变量（{@code getDirectVariable}）作为抛出载荷。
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
        return Either.left(result.getLeft());
      }
      signalName = result.get();
    } else {
      signalName = signal.getSignalName();
    }
    if (signalName == null || signalName.isBlank()) {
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

  /** 订阅中间捕获事件（定时/消息/信号/条件/链接）。 */
  public Either<String, Boolean> subscribeCatchEvent(
      final BpmnCatchEventElement element, final ActivityContent activityContext) {
    return subscribeCatchEvent(
        element, activityContext, activityContext.getActivityDefinitionKey());
  }

  /** 订阅捕获事件，允许指定订阅归属的 {@code activityDefinitionKey}（事件网关场景传候选捕获事件 id）。 */
  public Either<String, Boolean> subscribeCatchEvent(
      final BpmnCatchEventElement element,
      final ActivityContent activityContext,
      final String subscriptionActivityDefinitionKey) {
    if (element.isLink()) {
      // 链接捕获事件由同作用域抛出事件直接激活，无需建立等待订阅
      return Either.right(false);
    }
    final ScriptContext scriptContext = variableBehavior.scriptContext(activityContext);
    final EventSubscriptionSpec spec = EventSubscriptionContext.specOf(element, null);
    final EventSubscriptionContext context =
        new EventSubscriptionContext(
            SubscriptionTarget.ACTIVITY,
            activityContext,
            element,
            subscriptionActivityDefinitionKey,
            true,
            0,
            scriptContext);
    final Either<String, PreparedSubscription> prepared = prepareWithStrategy(context, spec);
    if (prepared == null) {
      return Either.right(true);
    }
    if (prepared.isLeft()) {
      return Either.left(prepared.getLeft());
    }
    if (prepared.get().immediateMatch()) {
      return Either.right(false);
    }
    prepared.get().emitter().run();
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
    final EventSubscriptionSpec spec =
        new EventSubscriptionSpec(false, true, false, false, false, null, message, null, null, 0);
    final EventSubscriptionContext context =
        new EventSubscriptionContext(
            SubscriptionTarget.ACTIVITY,
            activityContext,
            null,
            subscriptionActivityDefinitionKey,
            true,
            0,
            variableBehavior.scriptContext(activityContext));
    final Either<String, PreparedSubscription> prepared = prepareWithStrategy(context, spec);
    if (prepared.isLeft()) {
      return Either.left(prepared.getLeft());
    }
    prepared.get().emitter().run();
    return Either.right(true);
  }

  /** 订阅信号（IntermediateCatchEvent / EventBasedGateway 共享）。 */
  public Either<String, Boolean> subscribeSignalEvent(
      final BpmnSignal signal,
      final ActivityContent activityContext,
      final String subscriptionActivityDefinitionKey) {
    final EventSubscriptionSpec spec =
        new EventSubscriptionSpec(false, false, true, false, false, null, null, signal, null, 0);
    final EventSubscriptionContext context =
        new EventSubscriptionContext(
            SubscriptionTarget.ACTIVITY,
            activityContext,
            null,
            subscriptionActivityDefinitionKey,
            true,
            0,
            variableBehavior.scriptContext(activityContext));
    final Either<String, PreparedSubscription> prepared = prepareWithStrategy(context, spec);
    if (prepared.isLeft()) {
      return Either.left(prepared.getLeft());
    }
    prepared.get().emitter().run();
    return Either.right(true);
  }

  /** 订阅边界事件（两阶段预检模板，统一单定义与非并行 Multiple；重入幂等，避免 IncidentResolve 重试重复订阅）。 */
  public Either<String, Boolean> subscribeBoundaryEvent(
      final List<BpmnBoundaryEvent> boundaryEvents, final ActivityContent activityContext) {
    if (boundaryEvents == null || boundaryEvents.isEmpty()) {
      return Either.right(true);
    }
    if (hasExistingBoundarySubscriptions(activityContext.getActivityInstanceId())) {
      return Either.right(true);
    }
    final ScriptContext scriptContext = variableBehavior.scriptContext(activityContext);
    final List<Runnable> emitters = new ArrayList<>(boundaryEvents.size());
    BpmnBoundaryEvent firstMatchedInterrupting = null;
    for (final BpmnBoundaryEvent boundaryEvent : boundaryEvents) {
      final List<EventSubscriptionSpec> specs = specsOf(boundaryEvent);
      for (final EventSubscriptionSpec spec : specs) {
        final EventSubscriptionContext context =
            EventSubscriptionContext.fromDefinition(
                SubscriptionTarget.BOUNDARY_EVENT,
                activityContext,
                boundaryEvent,
                boundaryEvent.getId(),
                spec.eventDefinitionIndex(),
                scriptContext);
        final Either<String, PreparedSubscription> prepared = prepareWithStrategy(context, spec);
        if (prepared == null) {
          continue;
        }
        if (prepared.isLeft()) {
          return Either.left(prepared.getLeft());
        }
        final PreparedSubscription result = prepared.get();
        if (result.immediateMatch() && firstMatchedInterrupting == null) {
          firstMatchedInterrupting = boundaryEvent;
        }
        emitters.add(result.emitter());
      }
    }
    if (firstMatchedInterrupting != null) {
      triggerBoundaryEvent(
          activityContext.getValue(), firstMatchedInterrupting, activityContext.getRequestId());
      return Either.right(true);
    }
    for (final Runnable emitter : emitters) {
      emitter.run();
    }
    return Either.right(true);
  }

  /**
   * 订阅容器挂载的全部 Message / Signal / Timer / Conditional 事件子流程启动事件（两阶段预检模板，统一单定义与非并行 Multiple）。
   *
   * <p>全部动态表达式先求值校验，任一失败返回 {@code Left} 且零部分订阅；若存在中断型条件事件子流程在激活期即刻满足 {@code
   * true}，不再建立任何兄弟事件子流程订阅并立即触发该事件子流程，返回 {@code Right(false)} 提示跳过常规子节点启动。
   */
  public Either<String, Boolean> subscribeEventSubProcesses(
      final BpmnContainer container, final ActivityContent parentContext) {
    final List<BpmnContainer> eventSubprocesses = container.getEventSubprocesses();
    if (eventSubprocesses == null || eventSubprocesses.isEmpty()) {
      return Either.right(true);
    }
    final ScriptContext scriptContext = variableBehavior.scriptContext(parentContext);
    final List<Runnable> emitters = new ArrayList<>(eventSubprocesses.size());
    BpmnStartEvent firstMatchedInterrupting = null;
    for (final BpmnContainer eventSubProcess : eventSubprocesses) {
      final List<BpmnStartEvent> startEvents = eventSubProcess.getStartEvents();
      if (startEvents == null || startEvents.isEmpty()) {
        return Either.left("Event subprocess '" + eventSubProcess.getId() + "' has no start event");
      }
      final BpmnStartEvent startEvent = startEvents.getFirst();
      final List<EventSubscriptionSpec> specs = specsOf(startEvent);
      for (final EventSubscriptionSpec spec : specs) {
        final EventSubscriptionContext context =
            EventSubscriptionContext.fromDefinition(
                SubscriptionTarget.EVENT_SUB_PROCESS,
                parentContext,
                startEvent,
                startEvent.getId(),
                spec.eventDefinitionIndex(),
                scriptContext);
        final Either<String, PreparedSubscription> prepared = prepareWithStrategy(context, spec);
        if (prepared == null) {
          continue;
        }
        if (prepared.isLeft()) {
          return Either.left(prepared.getLeft());
        }
        final PreparedSubscription result = prepared.get();
        if (result.immediateMatch() && firstMatchedInterrupting == null) {
          firstMatchedInterrupting = startEvent;
        }
        emitters.add(result.emitter());
      }
    }
    if (firstMatchedInterrupting != null) {
      triggerEventSubProcess(parentContext, firstMatchedInterrupting);
      return Either.right(false);
    }
    for (final Runnable emitter : emitters) {
      emitter.run();
    }
    return Either.right(true);
  }

  private Either<String, PreparedSubscription> prepareWithStrategy(
      final EventSubscriptionContext context, final EventSubscriptionSpec spec) {
    for (final EventSubscriptionHandler handler : subscriptionHandlers) {
      if (handler.supports(spec)) {
        return handler.prepare(context, spec);
      }
    }
    return null;
  }

  private static List<EventSubscriptionSpec> specsOf(final BpmnCatchEventElement element) {
    if (element.isMultiple()) {
      final List<BpmnCatchEventDefinition> definitions = element.getEventDefinitions();
      final List<EventSubscriptionSpec> specs = new ArrayList<>(definitions.size());
      for (final BpmnCatchEventDefinition def : definitions) {
        specs.add(EventSubscriptionContext.specOf(element, def));
      }
      return specs;
    }
    return List.of(EventSubscriptionContext.specOf(element, null));
  }

  /** 触发边界事件活动实例（中断与非中断共享；中断取消逻辑在 {@code BoundaryEventProcessor} 执行）。 */
  public void triggerBoundaryEvent(
      final ActivityInstanceRecord hostRecord,
      final BpmnCatchEventElement boundaryEvent,
      final long requestId) {
    final ActivityInstanceRecord newActivityInstanceRecord = hostRecord.copyBase();
    newActivityInstanceRecord.setStartActivityDefinitionKey(hostRecord.getActivityDefinitionKey());
    newActivityInstanceRecord.setStartActivityInstanceId(hostRecord.getActivityInstanceId());
    newActivityInstanceRecord.setActivityInstanceId(
        writer.nextShardKey(hostRecord.getProcessInstanceId()));
    newActivityInstanceRecord.setActivityDefinitionKey(boundaryEvent.getId());
    newActivityInstanceRecord.setActivityDefinitionName(boundaryEvent.getName());
    newActivityInstanceRecord.setActivityDefinitionType(boundaryEvent.getElementType());
    newActivityInstanceRecord.setParentActivityInstanceId(hostRecord.getParentActivityInstanceId());
    newActivityInstanceRecord.setSequenceCounter(
        processInstance.getSequenceCounter(newActivityInstanceRecord.getProcessInstanceId()));
    writer.addCommand(
        newActivityInstanceRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        requestId,
        newActivityInstanceRecord);
  }

  /** 触发事件子流程实例（流程级与嵌套子流程级共享）。 */
  public void triggerEventSubProcess(
      final ActivityContent parentContext, final BpmnStartEvent startEvent) {
    final ProcessDefinitionRuntime processDefinition =
        bpmnResource.getRuntime(parentContext.getProcessDefinitionId());
    final BpmnContainer eventSubProcess =
        processDefinition
            .executableProcess()
            .getElementById(startEvent.getEventSubProcessId(), BpmnContainer.class);
    final long processInstanceId = parentContext.getProcessInstanceId();
    final long parentId = parentContext.getActivityInstanceId();
    final ActivityInstanceRecord espRecord = parentContext.copyBase();
    espRecord
        .setActivityInstanceId(writer.nextShardKey(processInstanceId))
        .setParentActivityInstanceId(parentId)
        .setStartActivityInstanceId(parentId)
        .setStartActivityDefinitionKey(startEvent.getId())
        .setActivityDefinitionKey(eventSubProcess.getId())
        .setActivityDefinitionName(eventSubProcess.getName())
        .setActivityDefinitionType(BpmnElementType.EVENT_SUB_PROCESS)
        .setSequenceCounter(processInstance.getSequenceCounter(processInstanceId));
    writer.addCommand(
        espRecord.getActivityInstanceId(),
        ActivityInstanceLifeCycle.ACTIVATING,
        parentContext.getRequestId(),
        espRecord);
  }

  /** 事件网关胜出分支推进（Timer / Message / Signal / Conditional 四触发源共享）。 */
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
    unsubscribeScoped(
        activityContext.getActivityInstanceId(), activityContext.getRequestId(), false);
  }

  /**
   * 仅卸载指定父容器下全部 {@code EVENT_SUB_PROCESS} 类型的 Timer / Message / Signal / Conditional
   * 订阅（保留同父容器上的边界事件订阅）。
   */
  public void unsubscribeEventSubProcesses(
      final long parentActivityInstanceId, final long requestId) {
    unsubscribeScoped(parentActivityInstanceId, requestId, true);
  }

  private void unsubscribeScoped(
      final long ownerActivityInstanceId, final long requestId, final boolean eventSubProcessOnly) {
    final List<TimerEventRecord> timers = new ArrayList<>();
    timer.visitorActivityTimerByActivityInstanceId(
        ownerActivityInstanceId,
        record -> {
          if (!eventSubProcessOnly
              || record.getTimerElementType() == TimerElementType.EVENT_SUB_PROCESS) {
            timers.add(copyTimer(record));
          }
          return true;
        });
    for (final TimerEventRecord record : timers) {
      final long timerId = record.getTimerId();
      record.setState(TimerState.CANCELED);
      record.setEndTime(writer.millis());
      writer.addSideEffect(() -> {
        dueDateChecker.onTimerCanceled(timerId);
        return true;
      });
      writer.addEvent(
          timerId, TimerLifeCycle.CANCELED, eventSubProcessOnly ? requestId : -1, record);
    }

    final List<MessageSubscriptionRecord> messages = new ArrayList<>();
    subscriptionMessage.visitorActivityMessageByActivityInstanceId(
        ownerActivityInstanceId,
        record -> {
          if (!eventSubProcessOnly
              || record.getMessageType() == MessageSubscriptionType.EVENT_SUB_PROCESS) {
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
        ownerActivityInstanceId,
        record -> {
          if (!eventSubProcessOnly
              || record.getSignalType() == SignalSubscriptionType.EVENT_SUB_PROCESS) {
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
          eventSubProcessOnly ? requestId : -1,
          record);
    }

    if (conditionalSubscription != null) {
      final List<ConditionalSubscriptionRecord> conditionals = new ArrayList<>();
      conditionalSubscription.visitorByActivityInstanceId(
          ownerActivityInstanceId,
          record -> {
            if (!eventSubProcessOnly
                || record.getSubscriptionType() == ConditionalSubscriptionType.EVENT_SUB_PROCESS) {
              final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
              copy.cloneFrom(record);
              conditionals.add(copy);
            }
            return true;
          });
      for (final ConditionalSubscriptionRecord record : conditionals) {
        writer.addEvent(
            record.getConditionalSubscriptionId(),
            ConditionalSubscriptionLifeCycle.CANCELED,
            requestId,
            record);
      }
    }
  }

  private boolean hasExistingBoundarySubscriptions(final long activityInstanceId) {
    final boolean[] found = {false};
    timer.visitorActivityTimerByActivityInstanceId(
        activityInstanceId,
        record -> {
          if (record.getTimerElementType() == TimerElementType.BOUNDARY_EVENT) {
            found[0] = true;
            return false;
          }
          return true;
        });
    if (found[0]) {
      return true;
    }
    subscriptionMessage.visitorActivityMessageByActivityInstanceId(
        activityInstanceId,
        record -> {
          if (record.getMessageType() == MessageSubscriptionType.BOUNDARY_EVENT) {
            found[0] = true;
            return false;
          }
          return true;
        });
    if (found[0]) {
      return true;
    }
    signalSubscription.visitorActivitySignalByActivityInstanceId(
        activityInstanceId,
        record -> {
          if (record.getSignalType() == SignalSubscriptionType.BOUNDARY_EVENT) {
            found[0] = true;
            return false;
          }
          return true;
        });
    if (found[0]) {
      return true;
    }
    if (conditionalSubscription != null) {
      conditionalSubscription.visitorByActivityInstanceId(
          activityInstanceId,
          record -> {
            if (record.getSubscriptionType() == ConditionalSubscriptionType.BOUNDARY_EVENT) {
              found[0] = true;
              return false;
            }
            return true;
          });
    }
    return found[0];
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
        .setTenantId(src.getTenantIdBuffer())
        .setEventDefinitionIndex(src.getEventDefinitionIndex());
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
        .setTenantId(src.getTenantIdBuffer())
        .setEventDefinitionIndex(src.getEventDefinitionIndex());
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
    subscribeToTimerEvent(
        timerProperties,
        interrupting,
        activityInstanceId,
        processInstanceId,
        processDefinitionId,
        processDefinitionKey,
        activityDefinitionKey,
        tenantId,
        timer,
        timerElementType,
        0);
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
      final TimerElementType timerElementType,
      final int eventDefinitionIndex) {
    subscribeToTimerEvent(
        timerProperties,
        interrupting,
        activityInstanceId,
        processInstanceId,
        processDefinitionId,
        processDefinitionKey,
        activityDefinitionKey,
        tenantId,
        timer,
        timerElementType,
        eventDefinitionIndex,
        -1L);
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
      final TimerElementType timerElementType,
      final int eventDefinitionIndex,
      final long sourceKey) {
    final long dueDate = timer.getDueDate(writer.millis());
    timerRecord.reset();
    final long baseKey = processInstanceId > 0 ? processInstanceId : sourceKey;
    final long timerId = baseKey > 0 ? writer.nextShardKey(baseKey) : writer.nextShardKey();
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
        .setTenantId(tenantId)
        .setEventDefinitionIndex(eventDefinitionIndex);
    writer.addSideEffect(() -> {
      // timerChecker 通过 onRecovered 实现重启恢复，因此 TimerCreatedApplier 中无需再入堆
      dueDateChecker.onTimerCreated(timerId, dueDate);
      return true;
    });
    writer.addEvent(timerId, TimerLifeCycle.CREATED, -1, timerRecord);
  }
}
