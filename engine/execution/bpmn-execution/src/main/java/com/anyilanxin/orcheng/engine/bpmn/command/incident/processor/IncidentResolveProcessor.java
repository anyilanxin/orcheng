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
package com.anyilanxin.orcheng.engine.bpmn.command.incident.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.incident.IncidentAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.incodent.IncidentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.incident.resolve.IncidentResolveResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.incident.IncidentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.incident.CommandApiIncidentValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;

/**
 * 事件解决命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class IncidentResolveProcessor extends IncidentAbstractProcessor {

  public IncidentResolveProcessor(final LogEventWriter writer) {
    super(writer);
  }

  @Override
  public void processRecord(final BusinessLogRecord<IncidentRecord> record) {
    final IncidentRecord incidentRecord = record.getValue();
    final long entityKey;
    @SuppressWarnings("rawtypes")
    final UnifiedRecordValue recordValue;
    switch (incidentRecord.getIncidentType()) {
      case ACTIVITY -> {
        entityKey = incidentRecord.getActivityInstanceId();
        recordValue = activityInstance.getRecord(entityKey);
      }
      case PROCESS_INSTANCE -> {
        entityKey = incidentRecord.getProcessInstanceId();
        recordValue = processInstance.getRecord(entityKey);
      }
      case USER_TASK -> {
        entityKey = incidentRecord.getTaskId();
        recordValue = userTask.getRecord(entityKey);
      }
      default -> {
        writer.adErrorResponse(record.getRequestId(), -1, "不支持的 incident 类型");
        return;
      }
    }
    if (recordValue == null) {
      writer.adErrorResponse(record.getRequestId(), -1, "incident 对应业务数据不存在");
      return;
    }
    incidentRecord.setEndTime(writer.millis());
    writer.addEvent(
        incidentRecord.getIncidentId(),
        IncidentLifeCycle.RESOLVED,
        record.getRequestId(),
        incidentRecord);
    writer.addCommand(
        entityKey, incidentRecord.getIncidentRecordLifeCycle(), record.getRequestId(), recordValue);
    final IncidentResolveResponseRecord response = new IncidentResolveResponseRecord();
    response
        .setIncidentId(incidentRecord.getIncidentId())
        .setTenantId(incidentRecord.getTenantIdBuffer());
    writer.adResponse(
        CommandApiIncidentValueLifeCycle.RESOLVE_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public IncidentLifeCycle processState() {
    return IncidentLifeCycle.RESOLVE;
  }
}
