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
package com.anyilanxin.orcheng.engine.bpmn.command.job.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BpmnJobDeliveryBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.job.JobAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * job 回退命令处理：流推送未送达（流断/网关写失败）或客户端 fail 重试时写 TIMED_OUT 事件回待激活（READY），
 * 与到期回退走同一存储迁移——随后优先重推健康流（协调器排除刚失败的流避免死循环），无可用流时节流广播唤醒长轮询。
 *
 * <p>幂等防御与 {@link JobTimeOutProcessor} 一致：job 已不存在（期间已完成）或激活租期已变更时静默跳过。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class JobWithdrawProcessor extends JobAbstractProcessor {
  private static final Logger LOG = LoggerFactory.getLogger(JobWithdrawProcessor.class);
  private final BpmnJobDeliveryBehavior deliveryBehavior;

  public JobWithdrawProcessor(final LogEventWriter writer) {
    super(writer);
    deliveryBehavior = writer.behavior().activationBehavior();
  }

  @Override
  public JobLifeCycle processState() {
    return JobLifeCycle.WITHDRAW;
  }

  @Override
  public void processRecord(final BusinessLogRecord<JobRecord> logRecord) {
    final long jobKey = logRecord.getKey();
    final Optional<JobRecord> currentOpt = job.query(jobKey);
    if (currentOpt.isEmpty()) {
      LOG.debug("回退命令跳过，job 已不存在 [jobKey: {}]", jobKey);
      return;
    }
    final JobRecord current = currentOpt.get();
    final JobRecord commandValue = logRecord.getValue();
    final long expectedDueDate = commandValue.getDueDate();
    if (current.getDueDate() <= 0 || current.getDueDate() != expectedDueDate) {
      LOG.debug(
          "回退命令跳过，job 激活租期已变更 [jobKey: {}, expectedDueDate: {}, currentDueDate: {}]",
          jobKey,
          expectedDueDate,
          current.getDueDate());
      return;
    }
    // 保留 fail 链路传入的 retries/retryBackOff/deniedReason 变更（若来自 PushFailureFallback 则与存储值一致）
    current.setRetries(commandValue.getRetries());
    current.setRetryBackOff(commandValue.getRetryBackOff());
    current.setDeniedReason(commandValue.getDeniedReasonBuffer());
    writer.addEvent(jobKey, JobLifeCycle.TIMED_OUT, logRecord.getRequestId(), current);
    // 拷贝一份供 side-effect 推送使用，避免共享 recordBuffer 被后续记录覆写
    deliveryBehavior.deliver(jobKey, current.copy());
  }
}
