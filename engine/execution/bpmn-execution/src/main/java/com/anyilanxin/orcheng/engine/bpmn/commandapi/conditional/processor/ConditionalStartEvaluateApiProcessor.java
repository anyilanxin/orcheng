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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.conditional.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessorSingleState;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalStartEvaluateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalStartEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;
import java.util.Optional;

/** BPMN 2.0.2 条件开始事件外部评估 API 处理器（D2：同步校验 + 落盘评估命令 + 立即返回异步受理回执，零 AsyncRequestRecord）。 */
public class ConditionalStartEvaluateApiProcessor
    implements LogEventProcessorSingleState<ConditionalEvaluateRequestRecord> {
  private final LogEventWriter writer;
  private final AuthorizationHandler authorization;
  private final ConditionalStartEvaluateRecord commandRecord = new ConditionalStartEvaluateRecord();
  private final ConditionalEvaluateResponseRecord responseRecord =
      new ConditionalEvaluateResponseRecord();

  public ConditionalStartEvaluateApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    authorization = new AuthorizationHandler(writer);
  }

  @Override
  public void processRecord(final BusinessLogRecord<ConditionalEvaluateRequestRecord> record) {
    final ConditionalEvaluateRequestRecord value = record.getValue();
    final String processDefinitionKey = value.getProcessDefinitionKey();
    try {
      authorization.checkEvaluateConditional(processDefinitionKey);
      authorization.checkTenantMatch(value.getTenantId(), "评估条件开始事件");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(
          record.getRequestId(), AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    final Optional<String> reserved =
        value.getVariables().keySet().stream().filter(VariableBehavior::isReservedName).findFirst();
    if (reserved.isPresent()) {
      writer.adErrorResponse(
          record.getRequestId(),
          -1,
          "变量名不允许使用引擎保留前缀 " + VariableBehavior.ENGINE_RESERVED_PREFIX + ": " + reserved.get());
      return;
    }
    if (!writer.timerChecker().isStartTimerGateOpen()) {
      writer.adErrorResponse(record.getRequestId(), -1, "当前分区启动事件闸门尚未开启，请稍后重试");
      return;
    }

    final long conditionalEvaluationId = writer.nextShardKey();
    commandRecord.reset();
    commandRecord
        .setConditionalEvaluationId(conditionalEvaluationId)
        .setTenantId(value.getTenantIdBuffer())
        .setProcessDefinitionKey(value.getProcessDefinitionKeyBuffer())
        .setVariables(value.getVariablesBuffer());

    writer.addCommand(
        conditionalEvaluationId,
        ConditionalStartEvaluateLifeCycle.EVALUATE,
        record.getRequestId(),
        0L,
        0L,
        commandRecord);

    responseRecord.reset();
    responseRecord
        .setConditionalEvaluationId(conditionalEvaluationId)
        .setTenantId(value.getTenantIdBuffer())
        .setProcessDefinitionKey(value.getProcessDefinitionKeyBuffer());
    writer.adResponse(
        CommandApiConditionalValueLifeCycle.EVALUATE_RESPONSE,
        record.getRequestId(),
        responseRecord);
  }

  @Override
  public ValueType valueType() {
    return ValueType.CONDITIONAL_API;
  }

  @Override
  public CommandApiConditionalValueLifeCycle valueLifeCycle() {
    return CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST;
  }
}
