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

import com.anyilanxin.orcheng.bpm.model.bpmn.impl.BpmnModelConstants;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.historycleanup.HistoryCleanupRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupTriggerSource;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.ImmutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.delay.ImmutableDelayRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;

/**
 * 历史清理行为：历史数据的过期清理语义。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class HistoryCleanupBehavior {
  private final LogEventWriter writer;
  private final ImmutableProcessInstanceRepository processInstance;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableBatchRepository batch;
  private final ImmutableDelayRepository delay;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final HistoryCleanupRecord cleanupRecord;
  private static final long DAY_MILLIS = 24 * 60 * 60 * 1000L;

  public HistoryCleanupBehavior(final LogEventWriter writer) {
    this.writer = writer;
    final ImmutableBusinessRepository repository = writer.getRepository();
    processInstance = repository.processInstanceRepository();
    activityInstance = repository.instanceRepository();
    bpmnResource = repository.bpmnResourceRepository();
    batch = repository.batchRepository();
    delay = repository.delayRepository();
    cleanupRecord = new HistoryCleanupRecord();
  }

  public void addHistoryCleanup(final ProcessInstanceRecord record) {
    // 优先走进程内运行时缓存取定义元数据，避免每次流程完结回表读取并拷贝整份 BPMN XML 字节数组
    final ProcessDefinitionRuntime runtime =
        bpmnResource.getRuntime(record.getProcessDefinitionId());
    final ProcessDefinitionRecord definitionRecord =
        runtime != null
            ? runtime.processDefinition()
            : bpmnResource.get(record.getProcessDefinitionId());
    final int configuredTtl =
        definitionRecord == null ? -1 : definitionRecord.getHistoryTimeToLive();
    final int historyTtl =
        configuredTtl > 0 ? configuredTtl : BpmnModelConstants.DEFAULT_HISTORY_TIME_TO_LIVE;
    final long processInstanceId = record.getProcessInstanceId();
    cleanupRecord.reset();
    cleanupRecord
        // 清理记录主键复用 processInstanceId（1:1 映射），便于用户手动清空时 O(1) 联删挂起的系统 TTL 记录
        .setHistoryCleanupId(processInstanceId)
        .setProcessInstanceId(processInstanceId)
        .setProcessDefinitionKey(record.getProcessDefinitionKeyBuffer())
        .setProcessDefinitionName(record.getProcessDefinitionNameBuffer())
        .setProcessDefinitionId(record.getProcessDefinitionId())
        .setDueDate(writer.millis() + historyTtl * DAY_MILLIS)
        .setStartTime(writer.millis())
        .setTenantId(record.getTenantIdBuffer())
        .setTriggerSource(HistoryCleanupTriggerSource.SYSTEM);
    // 添加 history ttl
    writer.addEvent(processInstanceId, HistoryCleanupLifeCycle.CREATED, -1, cleanupRecord);
  }
}
