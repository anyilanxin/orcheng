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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.signal.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.signal.SignalCorrelationApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalDistributeCorrelateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.signal.CommandApiSignalValueLifeCycle;
import java.util.Optional;

/**
 * 信号关联 API 处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class SignalCorrelationApiProcessor
    extends SignalCorrelationApiAbstractProcessor<SignalCorrelationRequestRecord> {
  final LogEventWriter writer;
  private final AuthorizationHandler authorization;
  private final SignalDistributeCorrelateRecord correlateRecord;
  private final SignalCorrelationResponseRecord response = new SignalCorrelationResponseRecord();

  public SignalCorrelationApiProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    authorization = new AuthorizationHandler(writer);
    correlateRecord = new SignalDistributeCorrelateRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<SignalCorrelationRequestRecord> record) {
    final SignalCorrelationRequestRecord value = record.getValue();
    final String signalName = value.getSignalName();
    if (signalName == null || signalName.isBlank()) {
      writer.adErrorResponse(record.getRequestId(), -1, "信号名称不能为空");
      return;
    }
    try {
      authorization.checkBroadcastSignal(signalName);
      authorization.checkTenantMatch(value.getTenantId(), "广播信号");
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
    final long signalBroadcastId = writer.nextShardKey();
    correlateRecord.reset();

    correlateRecord
        .setSignalName(value.getSignalNameBuffer())
        .setDistributeSignalSubscriptionId(signalBroadcastId)
        .setProcessInstanceId(value.getProcessInstanceId())
        .setVariables(value.getVariablesBuffer())
        .setTenantId(value.getTenantIdBuffer());

    writer.addCommand(
        signalBroadcastId,
        SignalDistributeCorrelateLifeCycle.CREATE,
        record.getRequestId(),
        correlateRecord);

    // 异步受理：命令入日志后立即回传受理回执（后台串行扇出广播）
    response.reset();
    response
        .setSignalBroadcastId(signalBroadcastId)
        .setSignalName(value.getSignalNameBuffer())
        .setProcessInstanceId(value.getProcessInstanceId())
        .setTenantId(value.getTenantIdBuffer());

    writer.adResponse(
        CommandApiSignalValueLifeCycle.CORRELATION_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public CommandApiSignalValueLifeCycle valueLifeCycle() {
    return CommandApiSignalValueLifeCycle.CORRELATION_REQUEST;
  }
}
