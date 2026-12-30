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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.processinstance.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.processinstance.ProcessInstanceApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.historycleanup.HistoryCleanupRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processinstance.deletehistory.ProcessInstanceDeleteHistoryRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processinstance.deletehistory.ProcessInstanceDeleteHistoryResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupTriggerSource;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.processinstance.CommandApiProcessInstanceValueLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.ImmutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.ImmutableHistoryCleanupRepository;
import java.util.Optional;

/**
 * 历史流程实例手动清空 API 处理器：校验目标实例已完结且存在于历史归档，发出 {@link HistoryCleanupLifeCycle#TRIGGERED} 事件（触发来源标记为
 * {@link HistoryCleanupTriggerSource#USER}），单事务内原子清除全部归档列族及挂起的系统 TTL 定时记录，并同步导出通知下游 Sink 清库。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ProcessInstanceDeleteHistoryProcessor
    extends ProcessInstanceApiAbstractProcessor<ProcessInstanceDeleteHistoryRequestRecord> {
  private final ImmutableHistoryArchiveRepository historyArchive;
  private final ImmutableHistoryCleanupRepository historyCleanup;
  private final AuthorizationHandler authorizationHandler;
  private final HistoryCleanupRecord cleanupRecord = new HistoryCleanupRecord();
  private final ProcessInstanceDeleteHistoryResponseRecord response =
      new ProcessInstanceDeleteHistoryResponseRecord();

  public ProcessInstanceDeleteHistoryProcessor(final LogEventWriter writer) {
    super(writer);
    final ImmutableBusinessRepository repository = writer.getRepository();
    historyArchive = repository.historyArchiveRepository();
    historyCleanup = repository.historyCleanupRepository();
    authorizationHandler = new AuthorizationHandler(writer);
  }

  @Override
  public CommandApiProcessInstanceValueLifeCycle valueLifeCycle() {
    return CommandApiProcessInstanceValueLifeCycle.DELETE_HISTORY_REQUEST;
  }

  @Override
  public void processRecord(
      final BusinessLogRecord<ProcessInstanceDeleteHistoryRequestRecord> record) {
    final long requestId = record.getRequestId();
    final long processInstanceId = record.getKey();
    try {
      authorizationHandler.checkDeleteHistory();
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(requestId, AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    final ProcessInstanceRecord archived = historyArchive.getProcessInstance(processInstanceId);
    if (archived == null) {
      if (processInstance.getRecord(processInstanceId) != null) {
        writer.adErrorResponse(requestId, -1, "流程实例尚未完结，无法清空历史数据: " + processInstanceId);
      } else {
        writer.adErrorResponse(requestId, -1, "已完结历史流程实例不存在: " + processInstanceId);
      }
      return;
    }

    // 查挂起的系统 TTL 记录（若存在）：携带其 dueDate 以便应用器联删 HISTORY_CLEANUP 与到期索引
    final Optional<HistoryCleanupRecord> pending = historyCleanup.query(processInstanceId);
    final long dueDate = pending.map(HistoryCleanupRecord::getDueDate).orElse(0L);
    final long startTime =
        pending.map(HistoryCleanupRecord::getStartTime).orElse(archived.getEndTime());
    final long now = writer.millis();

    cleanupRecord.reset();
    cleanupRecord
        .setHistoryCleanupId(processInstanceId)
        .setProcessInstanceId(processInstanceId)
        .setProcessDefinitionId(archived.getProcessDefinitionId())
        .setProcessDefinitionKey(archived.getProcessDefinitionKeyBuffer())
        .setProcessDefinitionName(archived.getProcessDefinitionNameBuffer())
        .setDueDate(dueDate)
        .setStartTime(startTime)
        .setEndTime(now)
        .setTenantId(archived.getTenantIdBuffer())
        .setTriggerSource(HistoryCleanupTriggerSource.USER);

    writer.addEvent(processInstanceId, HistoryCleanupLifeCycle.TRIGGERED, requestId, cleanupRecord);
    writer.adResponse(
        CommandApiProcessInstanceValueLifeCycle.DELETE_HISTORY_RESPONSE, requestId, response);
  }
}
