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
package com.anyilanxin.orcheng.engine.bpmn.command.conditional.processor;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessor;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalStartEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalStartEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ImmutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.utils.Either;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** BPMN 2.0.2 顶层条件开始事件后台评估处理器（D2 无状态独立求值 + D3 缺失变量容忍 + O(1) 游标续批）。 */
public class ConditionalStartEvaluateProcessor
    implements LogEventProcessor<ConditionalStartEvaluateRecord> {
  private static final Logger LOG =
      LoggerFactory.getLogger(ConditionalStartEvaluateProcessor.class);

  /** 单条 Raft 事务内联展开的条件开始订阅上限；超过部分经续批命令分块推进。 */
  static final int MAX_INLINE_FANOUT = 100;

  private final LogEventWriter writer;
  private final ImmutableConditionalEventRepository conditionalRepository;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final ProcessDefinitionBehavior processDefinitionBehavior;

  public ConditionalStartEvaluateProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    conditionalRepository = repository.conditionalEventRepository();
    bpmnResource = repository.bpmnResourceRepository();
    processDefinitionBehavior = writer.behavior().processDefinitionBehavior();
  }

  @Override
  public void processRecord(final BusinessLogRecord<ConditionalStartEvaluateRecord> record) {
    // 跨日志位置异步命令二次守卫：非 1 分区冷启动未开闸时跳过
    if (!writer.timerChecker().isStartTimerGateOpen()) {
      return;
    }
    final ConditionalStartEvaluateRecord value = record.getValue();
    final long requestId = record.getRequestId();
    final long cursor = record.getBatchOperationReferenceKey();
    final String tenantId = value.getTenantId();
    final String processDefinitionKey = value.getProcessDefinitionKey();
    final Map<String, Object> variables = value.getVariables();
    final ScriptContext scriptContext = () -> variables;

    final List<ConditionalSubscriptionRecord> batch = new ArrayList<>(MAX_INLINE_FANOUT + 1);
    final boolean[] hasMore = {false};
    conditionalRepository.visitorStartConditionalAfter(
        tenantId,
        processDefinitionKey,
        cursor,
        sub -> {
          if (batch.size() >= MAX_INLINE_FANOUT) {
            hasMore[0] = true;
            return false;
          }
          final ConditionalSubscriptionRecord copy = new ConditionalSubscriptionRecord();
          copy.cloneFrom(sub);
          batch.add(copy);
          return true;
        });

    for (final ConditionalSubscriptionRecord sub : batch) {
      if (!processDefinitionBehavior.isStartEventDefinitionActive(
          sub.getProcessDefinitionId(), sub.getProcessDefinitionKey(), sub.getTenantId())) {
        writer.addEvent(
            sub.getConditionalSubscriptionId(),
            ConditionalSubscriptionLifeCycle.CANCELED,
            requestId,
            sub);
        continue;
      }
      final ProcessDefinitionRuntime runtime =
          bpmnResource.getRuntime(sub.getProcessDefinitionId());
      if (runtime == null) {
        continue;
      }
      final BpmnStartEvent startEvent =
          runtime
              .executableProcess()
              .getElementById(sub.getActivityDefinitionKey(), BpmnStartEvent.class);
      final var condition =
          startEvent == null ? null : startEvent.resolveCondition(sub.getEventDefinitionIndex());
      if (condition == null) {
        continue;
      }

      // 单定义求值错误隔离：语法/类型错误记日志并跳过，不拖垮其他有效流程定义
      final Either<String, Boolean> evaluated = condition.evaluateConditionBoolean(scriptContext);
      if (evaluated.isLeft()) {
        LOG.warn(
            "Conditional start event evaluation failed for processDefinitionKey={} startEventId={}: {}",
            sub.getProcessDefinitionKey(),
            sub.getActivityDefinitionKey(),
            evaluated.getLeft());
        continue;
      }
      if (!Boolean.TRUE.equals(evaluated.get())) {
        continue;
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
              .setStartActivityDefinitionKey(sub.getActivityDefinitionKey())
              .setProcessDefinitionId(sub.getProcessDefinitionId())
              .setProcessDefinitionKey(sub.getProcessDefinitionKey())
              .setTenantId(sub.getTenantIdBuffer());
      writer.addCommand(
          instanceRecord.getProcessInstanceId(),
          ProcessInstanceLifeCycle.ACTIVATING,
          requestId,
          instanceRecord);
    }

    if (hasMore[0]) {
      final long nextCursor = batch.getLast().getConditionalSubscriptionId();
      final ConditionalStartEvaluateRecord continuation =
          new ConditionalStartEvaluateRecord()
              .setConditionalEvaluationId(value.getConditionalEvaluationId())
              .setTenantId(value.getTenantIdBuffer())
              .setProcessDefinitionKey(value.getProcessDefinitionKeyBuffer())
              .setVariables(value.getVariablesBuffer());
      writer.addCommand(
          writer.nextShardKey(),
          ConditionalStartEvaluateLifeCycle.EVALUATE,
          requestId,
          0L,
          nextCursor,
          continuation);
    }
  }

  @Override
  public ValueType valueType() {
    return ValueType.CONDITIONAL_START_EVALUATE;
  }

  @Override
  public ValueLifeCycle[] valueLifeCycles() {
    return new ValueLifeCycle[] {ConditionalStartEvaluateLifeCycle.EVALUATE};
  }
}
