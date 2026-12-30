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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;

import com.anyilanxin.orcheng.engine.bpmn.JobDeliveryPort;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.activate.JobInfoRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobBatchLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType;
import com.anyilanxin.orcheng.structpack.value.StringValue;
import com.anyilanxin.orcheng.structpack.value.ValueArray;
import java.time.InstantSource;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.agrona.DirectBuffer;

/**
 * 让处理器激活任务的 behavior 类。任何需要任务被激活并交给 job worker 处理的地方都应使用它。
 *
 * <p>编排模式：有可用消费流则先写 ACTIVATED 批事件（deadline/worker 随事件落账，存储层切激活态并登记到期索引），
 * 再经副作用推送——事件先于推送，事务提交后推送才发出； 无流则广播"该类型可消费"，job 留 READY 由 gateway 长轮询取走（拉取走标准命令通道，由批量激活处理器写同样的
 * ACTIVATED 事件）。 推送失败由 broker 侧 WITHDRAW 回退、超时由到期扫描兜底。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnJobDeliveryBehavior {
  private final LogEventWriter writer;
  private final InstantSource clock;
  private final VariableBehavior variableBehavior;
  private static final Map<String, Object> EMPTY_MAP = new HashMap<>();

  public BpmnJobDeliveryBehavior(
      final LogEventWriter writer, final VariableBehavior variableBehavior) {
    this.writer = writer;
    clock = writer.clock();
    this.variableBehavior = variableBehavior;
  }

  public void deliver(final long jobKey, final JobRecord jobRecord) {
    final JobDeliveryPort deliveryPort = writer.getJobDeliveryPort();
    if (deliveryPort == null) {
      // 派发面未装配（如独立引擎运行）：job 留 READY，由拉取链路兜底
      return;
    }
    final String jobType = jobRecord.getJobType();
    final String tenantId = bufferAsString(jobRecord.getTenantIdBuffer());
    final Optional<JobDeliveryPort.DeliveryChannel> stream =
        deliveryPort.pickStream(jobKey, jobType, tenantId);
    if (stream.isEmpty()) {
      writer.addSideEffect(
          () -> {
            deliveryPort.announceAvailable(jobType);
            return true;
          });
      return;
    }
    final JobDeliveryPort.DeliveryChannel channel = stream.get();
    // 激活租期来源=流注册声明的处理超时（与上游语义一致）：丢失推送最迟在该租期内被到期扫描回收回 READY
    final long deadline = clock.millis() + channel.timeoutMillis();
    final JobBatchRecord jobBatchRecord = new JobBatchRecord();
    jobBatchRecord.setBatchJobId(writer.nextShardKey(jobKey));
    jobBatchRecord.setJobType(jobType);
    jobBatchRecord.setMaxJobsActivate(1);
    // 消费归属：推送目标选定的 worker 随事件落 lockOwner——记住谁消费的
    jobBatchRecord.setWorker(channel.worker());
    jobBatchRecord.setDeadline(deadline);
    jobBatchRecord.jobKeys().add().setValue(jobKey);
    writer.addEvent(
        jobBatchRecord.getBatchJobId(), JobBatchLifeCycle.ACTIVATED, -1, jobBatchRecord);

    final int partitionId = writer.getPartitionId();
    final var fetchVariables = channel.fetchVariables();
    writer.addSideEffect(
        () -> {
          // 推送前水合作用域变量（按流订阅声明的 fetchVariables 裁剪，空列表=全量直传）
          final Map<String, Object> scope =
              scopeVariables(
                  jobRecord.getProcessInstanceId(),
                  jobRecord.getActivityInstanceId(),
                  jobRecord.getJobKind());
          jobRecord.setVariables(filterVariables(scope, fetchVariables));
          // 推送失败不回滚激活态：broker 侧写 WITHDRAW 回退，或由到期扫描回 READY（at-most-once 自愈）
          channel.push(jobKey, partitionId, deadline, jobRecord);
          return true;
        });
  }

  private static Map<String, Object> filterVariables(
      final Map<String, Object> scope, final Collection<String> fetchVariables) {
    if (fetchVariables == null || fetchVariables.isEmpty()) {
      return scope.isEmpty() ? EMPTY_MAP : scope;
    }
    final Map<String, Object> filtered = new HashMap<>(fetchVariables.size());
    for (final String key : fetchVariables) {
      filtered.put(key, scope.get(key));
    }
    return filtered;
  }

  public void collectVariable(final ValueArray<StringValue> variables, final JobInfoRecord record) {
    final Set<String> variableKeys = new HashSet<>();
    for (final StringValue stringValue : variables) {
      variableKeys.add(bufferAsString(stringValue.getValue()));
    }
    collectVariable(variableKeys, record);
  }

  public void collectVariable(
      final Collection<DirectBuffer> variables, final JobInfoRecord record) {
    final Set<String> variableKeys = new HashSet<>(variables.size());
    for (final DirectBuffer directBuffer : variables) {
      variableKeys.add(bufferAsString(directBuffer));
    }
    collectVariable(variableKeys, record);
  }

  private void collectVariable(final Set<String> variableKeys, final JobInfoRecord record) {
    final Map<String, Object> scope =
        scopeVariables(
            record.getProcessInstanceId(), record.getActivityInstanceId(), record.getJobKind());
    if (variableKeys.isEmpty()) {
      // 空 fetch 列表 = 直传全量变量（客户端侧 fetchVariables 为 no-op 桩、wire 契约即全量直传）
      record.setVariables(scope.isEmpty() ? EMPTY_MAP : scope);
      return;
    }
    final Map<String, Object> variable = new HashMap<>(variableKeys.size());
    for (final String key : variableKeys) {
      variable.put(key, scope.get(key));
    }
    record.setVariables(variable);
  }

  /** 作用域变量全量视图：流程级监听 job 取流程作用域，活动类 job 取活动作用域（含流程级合并视图） */
  private Map<String, Object> scopeVariables(
      final long processInstanceId, final long activityInstanceId, final JobKindType jobKind) {
    if (jobKind == JobKindType.PROCESS_LISTENER) {
      return variableBehavior.scriptContext(processInstanceId, processInstanceId).getVariable();
    }
    if (jobKind != JobKindType.UNKNOWN_ENUM_VALUE) {
      return variableBehavior.scriptContext(processInstanceId, activityInstanceId).getVariable();
    }
    return EMPTY_MAP;
  }
}
