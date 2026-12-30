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
package com.anyilanxin.orcheng.cluster.dispatch.command.admin.execution.processor;

import com.anyilanxin.orcheng.cluster.dispatch.ClusterDispatchLoggers;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.execution.AbstractAdminDispatchExecutionProcessor;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchExecutionState;
import com.anyilanxin.orcheng.protocol.admin.record.command.DispatchPlanState;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminDispatchPlanExecutionLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;

/**
 * 管理面执行明细下发：管理分区不产生引导与资源治理，负载即编码后的调度动作记录， 按执行类型路由到对应成员处理端（topic 由分区类型 + 执行类型推导）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class AdminDispatchExecutionExecutingProcessor
    extends AbstractAdminDispatchExecutionProcessor {
  protected final LogEventWriter writer;
  private final ClusterDispatchClient dispatchClient;
  private final AdminDomainStore repositoryAdmin;
  public static final Logger LOGGER = ClusterDispatchLoggers.CLUSTER_DISPATCH;

  public AdminDispatchExecutionExecutingProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    dispatchClient = writer.getDispatchClient();
    final SqliteAdminStore repository = writer.getRepository();
    repositoryAdmin = repository.adminRepository();
  }

  @Override
  public void processRecord(final AdminLogRecord<AdminDispatchPlanExecutionRecord> record) {
    final AdminDispatchPlanExecutionRecord value = record.getValue();
    final AdminDispatchPlanRecord dispatchPlan = repositoryAdmin.getDispatchPlan();
    if (dispatchPlan == null
        || dispatchPlan.getDispatchPlanId() != value.getDispatchPlanId()
        || dispatchPlan.getDispatchState() == DispatchPlanState.SUCCEED
        || dispatchPlan.getDispatchState() == DispatchPlanState.FAILED
        || dispatchPlan.getDispatchState() == DispatchPlanState.CANCELED) {
      LOGGER.info(
          "管理面调度计划不存在、已被覆盖或已终态，跳过明细下发。plan id:{}，execution id:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId());
      return;
    }
    // 终态守卫（对齐 ack 处理器）：看门狗重下发与 ack 回流存在在途竞态——ack 先落日志、EXECUTING 重下发命令后到时，
    // 无守卫会用 EXECUTED 事件把终态打回执行中（状态回退），后续重复 ack 还会二次推进后继明细；终态一律跳过
    final AdminDispatchPlanExecutionRecord stored =
        repositoryAdmin.getDispatchPlanExecution(value.getDispatchPlanExecutionId());
    if (stored == null) {
      LOGGER.warn("收到未知管理面执行明细下发命令，跳过。execution id:{}", value.getDispatchPlanExecutionId());
      return;
    }
    if (stored.getDispatchExecutionState() == DispatchExecutionState.SUCCEED
        || stored.getDispatchExecutionState() == DispatchExecutionState.FAILED) {
      LOGGER.info(
          "管理面执行明细已到达终态，跳过重复下发。plan id:{}，execution id:{}，state:{}",
          value.getDispatchPlanId(),
          value.getDispatchPlanExecutionId(),
          stored.getDispatchExecutionState());
      return;
    }
    final long requestId = record.getRequestId();
    value.setDispatchStartTime(writer.millis());
    writer.addEvent(
        value.getDispatchPlanExecutionId(),
        AdminDispatchPlanExecutionLifeCycle.EXECUTED,
        record.getRequestId(),
        value);
    LOGGER.info(
        "\n\n------->管理面当前执行信息。order:{}，execution id:{}，execution type:{}<-------\n",
        value.getExecutionOrder(),
        value.getDispatchPlanExecutionId(),
        value.getExecutionType());
    // 发出调度消息的同时注册 ack 看门狗：到期无响应由延迟任务重新下发；网络下发延后至日志追加与本地事务提交后执行
    scheduleExecutionRetry(requestId, value);
    final AdminDispatchPlanExecutionRecord snapshot = new AdminDispatchPlanExecutionRecord();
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
  public AdminDispatchPlanExecutionLifeCycle valueLifeCycle() {
    return AdminDispatchPlanExecutionLifeCycle.EXECUTING;
  }
}
