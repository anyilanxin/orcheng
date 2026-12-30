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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.commandapi.job.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ErrorPropagationPolicy;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.ScopeEventPropagationBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.job.JobApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.throwerror.JobThrowErrorRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.throwerror.JobThrowErrorResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.CommandApiJobValueLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;

/**
 * Job 抛出业务错误 API 处理器：校验后委托 {@link ScopeEventPropagationBehavior} 沿作用域链冒泡 Error， 并取消当前 job 防止被重复完成。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class JobThrowErrorApiProcessor
    extends JobApiAbstractProcessor<JobThrowErrorRequestRecord> {
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ScopeEventPropagationBehavior propagationBehavior;
  private final JobThrowErrorResponseRecord response = new JobThrowErrorResponseRecord();

  public JobThrowErrorApiProcessor(final LogEventWriter writer) {
    super(writer);
    this.activityInstance = writer.getRepository().instanceRepository();
    this.propagationBehavior = writer.behavior().scopeEventPropagationBehavior();
  }

  @Override
  public CommandApiJobValueLifeCycle valueLifeCycle() {
    return CommandApiJobValueLifeCycle.THROW_ERROR_REQUEST;
  }

  @Override
  public void innerProcessRecord(
      final BusinessLogRecord<JobThrowErrorRequestRecord> record, final JobRecord jobRecord) {
    final JobThrowErrorRequestRecord value = record.getValue();
    final String errorCode = value.getErrorCode();
    if (errorCode == null || errorCode.isBlank()) {
      writer.adErrorResponse(record.getRequestId(), -1, "errorCode 不能为空");
      return;
    }
    if (jobRecord.getState() != JobState.ACTIVE && jobRecord.getState() != JobState.PENDING) {
      writer.adErrorResponse(record.getRequestId(), -1, "job 状态不允许抛出错误: " + jobRecord.getState());
      return;
    }
    final ActivityInstanceRecord hostRecord =
        activityInstance.getRecord(jobRecord.getActivityInstanceId());
    if (hostRecord == null || hostRecord.getState() != ActivityInstanceState.ACTIVE) {
      writer.adErrorResponse(record.getRequestId(), -1, "job 所属活动不存在或已非活跃");
      return;
    }
    // 检查是否为监听器 Job：监听器 Job 不允许在 BPMN 错误传播中直接按普通活动处理
    if (jobRecord.getJobKind()
        != com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType.ACTIVITY) {
      writer.adErrorResponse(
          record.getRequestId(), -1, "监听器 Job 不支持抛出业务错误: " + jobRecord.getJobKind());
      return;
    }
    response.reset();
    response.setJobId(value.getJobId());
    writer.adResponse(
        CommandApiJobValueLifeCycle.THROW_ERROR_RESPONSE, record.getRequestId(), response);

    // 取消当前 job，避免在错误传播或 Incident 停留期间被重复完成
    writer.addCommand(
        jobRecord.getJobId(), JobLifeCycle.CANCELING, record.getRequestId(), jobRecord);

    final ActivityContent hostContent = new ActivityContent(hostRecord, record.getRequestId());
    final var outcome =
        propagationBehavior.propagate(
            ErrorPropagationPolicy.INSTANCE,
            hostContent,
            errorCode,
            value.getErrorMessage(),
            value.getVariablesBuffer(),
            true);
    if (outcome
        == com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation.PropagationOutcome
            .UNHANDLED_INCIDENT) {
      // 未捕获错误挂 Incident 后，先退订既有边界事件订阅避免解决重试重放 ACTIVATED 时重复订阅
      writer.behavior().catchEvent().unsubscribeEvent(hostContent);
    }
  }
}
