/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.cluster.dispatch.command.business.execution.processor;

import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.business.execution.AbstractBusinessDispatchExecutionProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.business.BusinessDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.business.BusinessDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.store.admin.modules.business.BusinessStore;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;

/**
 * 业务面执行明细执行中命令处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessDispatchExecutionExecutingProcessor
    extends AbstractBusinessDispatchExecutionProcessor {
  protected final LogEventWriter writer;
  private final ClusterDispatchClient dispatchClient;
  private final BusinessStore repositoryBusiness;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;

  public BusinessDispatchExecutionExecutingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    dispatchClient = writer.getDispatchClient();
    repositoryBusiness = writer.getRepository().businessRepository();
  }

  @Override
  public void processRecord(final AdminLogRecord<BusinessDispatchPlanExecutionRecord> record) {
    final BusinessDispatchPlanExecutionRecord value = record.getValue();
    final BusinessDispatchPlanRecord dispatchPlan =
        repositoryBusiness.getDispatchPlan(value.getDispatchPlanId());
    if (dispatchPlan == null
        || dispatchPlan.getDispatchState() == DispatchPlanState.SUCCEED
        || dispatchPlan.getDispatchState() == DispatchPlanState.FAILED
        || dispatchPlan.getDispatchState() == DispatchPlanState.CANCELED) {
      LOGGER.info(
          "业务面调度计划不存在或已终态，跳过明细下发。plan id:{}，execution id:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId());
      return;
    }
    final BusinessDispatchPlanExecutionRecord stored =
        repositoryBusiness.getDispatchPlanExecution(
            value.getDispatchPlanId(), value.getDispatchPlanExecutionId());
    if (stored == null) {
      LOGGER.warn(
          "收到未知业务面执行明细下发命令，跳过。plan id:{}，execution id:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId());
      return;
    }
    if (stored.getDispatchExecutionState() == DispatchExecutionState.SUCCEED
        || stored.getDispatchExecutionState() == DispatchExecutionState.FAILED) {
      LOGGER.info(
          "业务面执行明细已到达终态，跳过重复下发。plan id:{}，execution id:{}，state:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId(),
          stored.getDispatchExecutionState());
      return;
    }
    final long requestId = record.getRequestId();
    value.setDispatchExecutionState(DispatchExecutionState.EXECUTED);
    value.setDispatchStartTime(writer.millis());
    writer.addEvent(
        value.getDispatchPlanExecutionId(),
        BusinessDispatchPlanExecutionLifeCycle.EXECUTED,
        record.getRequestId(),
        value);
    LOGGER.info(
        "\n\n------->当前执行信息。order:{},execution id:{}，execution type:{}<-------\n",
        value.getExecutionOrder(),
        value.getDispatchPlanExecutionId(),
        value.getExecutionType());
    // 发出调度消息的同时注册 ack 看门狗：到期无响应由延迟任务重新下发；网络下发延后至日志追加与本地事务提交后执行
    scheduleExecutionRetry(requestId, value);
    final BusinessDispatchPlanExecutionRecord snapshot = new BusinessDispatchPlanExecutionRecord();
    final UnsafeBuffer snapshotBuffer = new UnsafeBuffer(new byte[value.getLength()]);
    value.write(snapshotBuffer, 0);
    snapshot.wrap(snapshotBuffer, 0, snapshotBuffer.capacity());
    final byte[] planData = snapshot.getPlanData();
    writer.addSideEffect(
        () -> {
          dispatchClient.send(snapshot, planData);
          return true;
        });
  }

  @Override
  public BusinessDispatchPlanExecutionLifeCycle valueLifeCycle() {
    return BusinessDispatchPlanExecutionLifeCycle.EXECUTING;
  }
}
