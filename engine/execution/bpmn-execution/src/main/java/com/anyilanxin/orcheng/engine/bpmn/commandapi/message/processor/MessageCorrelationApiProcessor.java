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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.message.processor;

import static com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue.DEFAULT_COLLECTOR_KEY;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.message.MessageCorrelationApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.message.CommandApiMessageValueLifeCycle;
import java.util.Optional;

/**
 * 消息关联 API 处理器（异步受理：同步门户校验并写命令后立即返回受理回执，后台串行分发关联）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class MessageCorrelationApiProcessor
    extends MessageCorrelationApiAbstractProcessor<MessageCorrelationRequestRecord> {
  final LogEventWriter writer;
  private final AuthorizationHandler authorization;
  private final MessageDistributeCorrelateRecord correlateRecord;
  private final MessageCorrelationResponseRecord response = new MessageCorrelationResponseRecord();

  public MessageCorrelationApiProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    authorization = new AuthorizationHandler(writer);
    correlateRecord = new MessageDistributeCorrelateRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<MessageCorrelationRequestRecord> record) {
    final MessageCorrelationRequestRecord value = record.getValue();
    final String messageName = value.getMessageName();
    if (messageName == null || messageName.isBlank()) {
      writer.adErrorResponse(record.getRequestId(), -1, "消息名称不能为空");
      return;
    }
    try {
      authorization.checkCorrelateMessage(messageName);
      authorization.checkTenantMatch(value.getTenantId(), "关联消息");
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
    final String correlationKey = value.getCorrelationKey();
    final boolean isStartMessage =
        correlationKey == null
            || correlationKey.isEmpty()
            || DEFAULT_COLLECTOR_KEY.equals(correlationKey);
    if (isStartMessage && value.getProcessInstanceId() > 0) {
      writer.adErrorResponse(
          record.getRequestId(),
          -1,
          "消息启动事件不支持指定 processInstanceId: " + value.getProcessInstanceId());
      return;
    }
    if (isStartMessage && !writer.timerChecker().isStartTimerGateOpen()) {
      writer.adErrorResponse(record.getRequestId(), -1, "分区启动同步尚未就绪，暂不受理消息启动请求");
      return;
    }

    final long messageCorrelationId = writer.nextShardKey();
    correlateRecord.reset();

    correlateRecord
        .setCorrelationKey(value.getCorrelationKeyBuffer())
        .setDistributeMessageSubscriptionId(messageCorrelationId)
        .setMessageName(value.getMessageNameBuffer())
        .setProcessInstanceId(value.getProcessInstanceId())
        .setVariables(value.getVariablesBuffer())
        .setTenantId(value.getTenantIdBuffer());

    writer.addCommand(
        messageCorrelationId,
        MessageDistributeCorrelateLifeCycle.CREATE,
        record.getRequestId(),
        correlateRecord);

    // 异步受理：命令入日志后立即回传受理回执，避免跨分区分发等待超时
    response.reset();
    response
        .setMessageCorrelationId(messageCorrelationId)
        .setMessageName(value.getMessageNameBuffer())
        .setCorrelationKey(value.getCorrelationKeyBuffer())
        .setProcessInstanceId(value.getProcessInstanceId())
        .setTenantId(value.getTenantIdBuffer());

    writer.adResponse(
        CommandApiMessageValueLifeCycle.CORRELATION_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public CommandApiMessageValueLifeCycle valueLifeCycle() {
    return CommandApiMessageValueLifeCycle.CORRELATION_REQUEST;
  }
}
