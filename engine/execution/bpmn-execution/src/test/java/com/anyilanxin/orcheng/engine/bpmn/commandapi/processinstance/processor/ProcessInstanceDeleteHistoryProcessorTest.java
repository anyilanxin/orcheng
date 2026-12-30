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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.historycleanup.HistoryCleanupRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processinstance.deletehistory.ProcessInstanceDeleteHistoryRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupTriggerSource;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.processinstance.CommandApiProcessInstanceValueLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * 历史流程实例手动清空处理器单元测试：验证用户触发事件携带 USER 来源与挂起 dueDate、运行中或不存在实例均明确拒绝。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class ProcessInstanceDeleteHistoryProcessorTest {

  @Test
  void shouldEmitUserTriggeredCleanupEventWithPendingDueDate() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository()).thenReturn(repo);
    when(writer.millis()).thenReturn(5000L);

    final long instanceId = 1001L;
    final ProcessInstanceRecord archived =
        new ProcessInstanceRecord()
            .setProcessInstanceId(instanceId)
            .setProcessDefinitionId(20L)
            .setProcessDefinitionKey("order-proc")
            .setProcessDefinitionName("订单流程")
            .setState(ProcessInstanceState.COMPLETED)
            .setEndTime(2000L)
            .setTenantId("tenant-a");
    when(repo.historyArchiveRepository().getProcessInstance(instanceId)).thenReturn(archived);

    final HistoryCleanupRecord pending =
        new HistoryCleanupRecord()
            .setHistoryCleanupId(instanceId)
            .setProcessInstanceId(instanceId)
            .setDueDate(99999L)
            .setStartTime(2000L);
    when(repo.historyCleanupRepository().query(instanceId)).thenReturn(Optional.of(pending));

    final BusinessLogRecord<ProcessInstanceDeleteHistoryRequestRecord> log =
        mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(instanceId);
    when(log.getRequestId()).thenReturn(77L);
    when(log.getValue()).thenReturn(new ProcessInstanceDeleteHistoryRequestRecord());

    new ProcessInstanceDeleteHistoryProcessor(writer).processRecord(log);

    final ArgumentCaptor<HistoryCleanupRecord> captor =
        ArgumentCaptor.forClass(HistoryCleanupRecord.class);
    verify(writer)
        .addEvent(eq(instanceId), eq(HistoryCleanupLifeCycle.TRIGGERED), eq(77L), captor.capture());
    final HistoryCleanupRecord emitted = captor.getValue();
    assertEquals(HistoryCleanupTriggerSource.USER, emitted.getTriggerSource());
    assertEquals(instanceId, emitted.getHistoryCleanupId());
    assertEquals(instanceId, emitted.getProcessInstanceId());
    assertEquals(99999L, emitted.getDueDate());
    assertEquals("order-proc", emitted.getProcessDefinitionKey());
    verify(writer)
        .adResponse(
            eq(CommandApiProcessInstanceValueLifeCycle.DELETE_HISTORY_RESPONSE), eq(77L), any());
  }

  @Test
  void shouldRejectRunningProcessInstance() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository()).thenReturn(repo);

    final long instanceId = 1002L;
    when(repo.historyArchiveRepository().getProcessInstance(instanceId)).thenReturn(null);
    when(repo.processInstanceRepository().getRecord(instanceId))
        .thenReturn(new ProcessInstanceRecord().setProcessInstanceId(instanceId));

    final BusinessLogRecord<ProcessInstanceDeleteHistoryRequestRecord> log =
        mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(instanceId);
    when(log.getRequestId()).thenReturn(88L);

    new ProcessInstanceDeleteHistoryProcessor(writer).processRecord(log);

    verify(writer).adErrorResponse(eq(88L), anyInt(), contains("尚未完结"));
    verify(writer, never()).addEvent(anyLong(), any(), anyLong(), any());
  }

  @Test
  void shouldRejectMissingProcessInstance() {
    final LogEventWriter writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    when(writer.getRepository()).thenReturn(repo);

    final long instanceId = 1003L;
    when(repo.historyArchiveRepository().getProcessInstance(instanceId)).thenReturn(null);
    when(repo.processInstanceRepository().getRecord(instanceId)).thenReturn(null);

    final BusinessLogRecord<ProcessInstanceDeleteHistoryRequestRecord> log =
        mock(BusinessLogRecord.class);
    when(log.getKey()).thenReturn(instanceId);
    when(log.getRequestId()).thenReturn(99L);

    new ProcessInstanceDeleteHistoryProcessor(writer).processRecord(log);

    verify(writer).adErrorResponse(eq(99L), anyInt(), contains("不存在"));
    verify(writer, never()).addEvent(anyLong(), any(), anyLong(), any());
  }
}
