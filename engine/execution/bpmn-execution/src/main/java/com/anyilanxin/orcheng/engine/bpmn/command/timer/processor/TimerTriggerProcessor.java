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
package com.anyilanxin.orcheng.engine.bpmn.command.timer.processor;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.CronTimer;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Interval;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.RepeatingInterval;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.time.Timer;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerAbstractProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.utils.Either;
import java.time.Instant;
import java.util.Map;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 定时器触发处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class TimerTriggerProcessor extends TimerAbstractProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(TimerTriggerProcessor.class);

  public TimerTriggerProcessor(final LogEventWriter writer) {
    super(writer);
  }

  @Override
  public void processRecord(final BusinessLogRecord<TimerEventRecord> record) {
    final TimerEventRecord value = record.getValue();
    final long timerId = value.getTimerId();
    LOG.debug("Triggering timer {}", timerId);
    // 极简 TRIGGER 命令仅携 timerId/dueDate，全部业务属性以主表权威记录 query 为准（零重复点查）。
    final TimerEventRecord query = timer.query(timerId);
    if (query == null) {
      LOG.debug("Timer {} may have been cancelled", timerId);
      return;
    }
    writer.observeTimerDueLag(query.getDueDate());
    final TimerElementType timerElementType = query.getTimerElementType();
    if (timerElementType == TimerElementType.PROCESS_START_EVENT) {
      // 触发前版本护栏：若开始定时所属定义已过期或已挂起，取消该定时器而不触发实例创建
      final ProcessDefinitionRecord latest =
          bpmnResource.get(query.getProcessDefinitionKey(), query.getTenantId());
      if (latest == null
          || latest.getProcessDefinitionId() != query.getProcessDefinitionId()
          || latest.isSuspension()) {
        LOG.info(
            "Cancelling stale or suspended start timer {} for definition {} (latest={})",
            timerId,
            query.getProcessDefinitionId(),
            latest == null ? "null" : latest.getProcessDefinitionId());
        query.setEndTime(writer.millis());
        query.setState(TimerState.CANCELED);
        writer.addEvent(timerId, TimerLifeCycle.CANCELED, record.getRequestId(), query);
        return;
      }
    }
    final ProcessDefinitionRuntime processDefinition =
        bpmnResource.getRuntime(query.getProcessDefinitionId());
    final BpmnCatchEventElement catchEvent =
        processDefinition
            .executableProcess()
            .getElementById(query.getActivityDefinitionKey(), BpmnCatchEventElement.class);
    query.setEndTime(writer.millis());
    query.setState(TimerState.TRIGGERED);
    writer.addEvent(timerId, TimerLifeCycle.TRIGGERED, record.getRequestId(), query);
    if (timerElementType == TimerElementType.PROCESS_START_EVENT) {
      final long processInstanceId = writer.nextShardKey(timerId);
      final ProcessInstanceRecord instanceRecord =
          new ProcessInstanceRecord()
              .setProcessInstanceId(processInstanceId)
              .setRootProcessInstanceId(processInstanceId)
              .setLifeCycle(ProcessInstanceLifeCycle.ACTIVATING)
              .setBusinessKey("")
              .setStartUserId("SYSTEM")
              .setStartActivityDefinitionKey(catchEvent.getId())
              .setProcessDefinitionId(query.getProcessDefinitionId())
              .setProcessDefinitionKey(query.getProcessDefinitionKey())
              .setTenantId(query.getTenantIdBuffer());
      // 创建流程实例命令
      writer.addCommand(
          instanceRecord.getProcessInstanceId(),
          ProcessInstanceLifeCycle.ACTIVATING,
          record.getRequestId(),
          instanceRecord);
    } else if (timerElementType == TimerElementType.ACTIVITY) {
      // 对于中间事件，定时任务不应该循环执行，应该是一次性的
      final ActivityInstanceRecord instanceRecord =
          activityInstance.getRecord(query.getActivityInstanceId());
      if (instanceRecord == null) {
        LOG.debug(
            "Timer {} triggered but activity instance {} no longer exists",
            timerId,
            query.getActivityInstanceId());
        return;
      }
      if (instanceRecord.getActivityDefinitionType() == BpmnElementType.EVENT_BASED_GATEWAY) {
        if (instanceRecord.getState() == ActivityInstanceState.COMPLETED
            || instanceRecord.getState() == ActivityInstanceState.TERMINATED
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.COMPLETING
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.COMPLETING_AFTER
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.COMPLETED
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.TERMINATING
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.TERMINATING_AFTER
            || instanceRecord.getLifeCycle() == ActivityInstanceLifeCycle.TERMINATED) {
          LOG.debug(
              "Event-based gateway {} already completing/terminated for timer {}",
              instanceRecord.getActivityInstanceId(),
              timerId);
          return;
        }
        catchEventBehavior.completeEventBasedGatewayBranch(
            instanceRecord, query.getActivityDefinitionKey(), null, record.getRequestId());
        return;
      }
      writer.addCommand(
          instanceRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.COMPLETING,
          record.getRequestId(),
          instanceRecord);
      return;
    } else if (timerElementType == TimerElementType.BOUNDARY_EVENT) {
      final ActivityInstanceRecord instanceRecord =
          activityInstance.getRecord(query.getActivityInstanceId());
      if (instanceRecord == null || instanceRecord.getState() != ActivityInstanceState.ACTIVE) {
        LOG.debug(
            "Boundary timer {} triggered but activity instance {} is no longer ACTIVE",
            timerId,
            query.getActivityInstanceId());
        return;
      }
      // 如果是中断，则需要先结束引用流程实例。否则直接发起时间触发(由边界事件创建批处理中断)
      final ActivityInstanceRecord newActivityInstanceRecord = instanceRecord.copyBase();
      newActivityInstanceRecord.setStartActivityDefinitionKey(
          instanceRecord.getActivityDefinitionKey());
      newActivityInstanceRecord.setStartActivityInstanceId(instanceRecord.getActivityInstanceId());
      newActivityInstanceRecord.setActivityInstanceId(
          writer.nextShardKey(instanceRecord.getProcessInstanceId()));
      newActivityInstanceRecord.setActivityDefinitionKey(catchEvent.getId());
      newActivityInstanceRecord.setActivityDefinitionName(catchEvent.getName());
      newActivityInstanceRecord.setActivityDefinitionType(catchEvent.getElementType());
      newActivityInstanceRecord.setParentActivityInstanceId(
          instanceRecord.getParentActivityInstanceId());
      newActivityInstanceRecord.setSequenceCounter(
          processInstance.getSequenceCounter(newActivityInstanceRecord.getProcessInstanceId()));

      writer.addCommand(
          newActivityInstanceRecord.getActivityInstanceId(),
          ActivityInstanceLifeCycle.ACTIVATING,
          record.getRequestId(),
          newActivityInstanceRecord);
      // 如果是中断，则不在触发创建定时任务
      if (query.isInterrupting()) {
        return;
      }
    } else if (timerElementType == TimerElementType.EVENT_SUB_PROCESS) {
      final long processInstanceId = query.getProcessInstanceId();
      final long parentId = query.getActivityInstanceId();
      final ActivityInstanceRecord parentScope;
      if (parentId == processInstanceId) {
        final ProcessInstanceRecord piRecord = processInstance.getRecord(processInstanceId);
        if (piRecord == null
            || piRecord.getState() == ProcessInstanceState.COMPLETED
            || piRecord.getState() == ProcessInstanceState.TERMINATING
            || piRecord.getState() == ProcessInstanceState.TERMINATED) {
          LOG.debug(
              "Event subprocess timer {} triggered but process instance {} is unavailable",
              timerId,
              processInstanceId);
          return;
        }
        parentScope =
            new ActivityInstanceRecord()
                .setActivityInstanceId(processInstanceId)
                .setProcessInstanceId(processInstanceId)
                .setRootProcessInstanceId(piRecord.getRootProcessInstanceId())
                .setProcessDefinitionId(piRecord.getProcessDefinitionId())
                .setProcessDefinitionKey(piRecord.getProcessDefinitionKeyBuffer())
                .setTenantId(piRecord.getTenantIdBuffer());
      } else {
        parentScope = activityInstance.getRecord(parentId);
        if (parentScope == null || parentScope.getState() != ActivityInstanceState.ACTIVE) {
          LOG.debug(
              "Event subprocess timer {} triggered but container {} is no longer ACTIVE",
              timerId,
              parentId);
          return;
        }
      }
      final boolean interrupting = query.isInterrupting();
      if (interrupting) {
        // 中断型定时事件子流程触发：先同步卸载同父容器下全部兄弟事件子流程订阅
        // 注意：unsubscribeEventSubProcesses 会复用仓储 recordBuffer 覆盖 query，必须先快照 interrupting
        catchEventBehavior.unsubscribeEventSubProcesses(parentId, record.getRequestId());
      }
      catchEventBehavior.triggerEventSubProcess(
          new ActivityContent(parentScope, record.getRequestId()), (BpmnStartEvent) catchEvent);
      if (interrupting) {
        return;
      }
    }
    if (shouldReschedule(query)) {
      rescheduleTimer(query, catchEvent, timerElementType, record.getRequestId());
    }
  }

  private void rescheduleTimer(
      final TimerEventRecord record,
      final BpmnCatchEventElement catchEvent,
      final TimerElementType timerElementType,
      final long requestId) {
    final ScriptContext scriptContext = createScriptContext(record, timerElementType);
    final BpmnCatchEventElement.TimerProperties timerProperties =
        catchEvent.resolveTimerProperties(record.getEventDefinitionIndex());
    if (timerProperties == null) {
      LOG.error(
          "Timer {} reschedule failed: missing timer definition at index {} on '{}'",
          record.getTimerId(),
          record.getEventDefinitionIndex(),
          catchEvent.getId());
      return;
    }
    final Function<ScriptContext, Either<String, Timer>> timerFactory =
        timerProperties.getTimerFactory();
    final Either<String, Timer> apply = timerFactory.apply(scriptContext);
    if (apply.isLeft()) {
      final String message = "定时器重新调度失败: " + apply.getLeft();
      if (timerElementType == TimerElementType.ACTIVITY
          || timerElementType == TimerElementType.BOUNDARY_EVENT) {
        final ActivityInstanceRecord instanceRecord =
            activityInstance.getRecord(record.getActivityInstanceId());
        if (instanceRecord != null) {
          writer
              .behavior()
              .incidentBehavior()
              .createActivityIncident(
                  new ActivityContent(instanceRecord, requestId),
                  ActivityInstanceLifeCycle.ACTIVATED,
                  message);
          return;
        }
      }
      LOG.error("Timer {} reschedule failed: {}", record.getTimerId(), apply.getLeft());
      return;
    }
    final Timer timer = apply.get();
    final Timer refreshedTimer = refreshTimer(timer, record);
    catchEventBehavior.subscribeToTimerEvent(
        timerProperties,
        catchEvent.isInterrupting(),
        record.getActivityInstanceId(),
        record.getProcessInstanceId(),
        record.getProcessDefinitionId(),
        record.getProcessDefinitionKeyBuffer(),
        catchEvent.getId(),
        record.getTenantIdBuffer(),
        refreshedTimer,
        timerElementType,
        record.getEventDefinitionIndex(),
        record.getTimerId());
  }

  private ScriptContext createScriptContext(
      final TimerEventRecord record, final TimerElementType timerElementType) {
    if (timerElementType == TimerElementType.ACTIVITY
        || timerElementType == TimerElementType.BOUNDARY_EVENT) {
      return variableBehavior.scriptContext(
          record.getProcessInstanceId(), record.getActivityInstanceId());
    } else if (timerElementType == TimerElementType.EVENT_SUB_PROCESS) {
      final long scopeId =
          record.getActivityInstanceId() == record.getProcessInstanceId()
              ? -1L
              : record.getActivityInstanceId();
      return variableBehavior.scriptContext(record.getProcessInstanceId(), scopeId);
    } else {
      return Map::of;
    }
  }

  private Timer refreshTimer(final Timer timer, final TimerEventRecord record) {
    if (timer instanceof CronTimer) {
      return timer;
    }
    int repetitions = record.getRepetitions();
    if (repetitions != RepeatingInterval.INFINITE) {
      repetitions--;
    }
    // 使用定时器上次的 due date 而非当前时间，避免时间漂移。
    final Interval refreshedInterval =
        timer.getInterval().withStart(Instant.ofEpochMilli(record.getDueDate()));
    return new RepeatingInterval(record.getTimerContent(), repetitions, refreshedInterval);
  }

  private boolean shouldReschedule(final TimerEventRecord value) {
    return value.getRepetitions() == RepeatingInterval.INFINITE || value.getRepetitions() > 1;
  }

  @Override
  public TimerLifeCycle valueLifeCycle() {
    return TimerLifeCycle.TRIGGER;
  }
}
