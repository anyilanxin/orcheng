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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.variable.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.variable.VariableApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.variable.VariableRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.variable.update.VariableUpdateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.variable.update.VariableUpdateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.variable.VariableLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.variable.CommandApiVariableValueLifeCycle;
import java.util.Map;

/**
 * 变量更新 API 处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class VariableUpdateApiProcessor
    extends VariableApiAbstractProcessor<VariableUpdateRequestRecord> {
  /** 单次变量更新 API 允许的最大载荷字节数（1 MiB），防止撑爆 Raft 批帧。 */
  static final int MAX_VARIABLES_PAYLOAD_BYTES = 1024 * 1024;
  final LogEventWriter writer;
  private final AuthorizationHandler authorization;
  private final VariableUpdateResponseRecord response;
  private final VariableRecord variableRecord;

  public VariableUpdateApiProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    authorization = new AuthorizationHandler(writer);
    variableRecord = new VariableRecord();
    response = new VariableUpdateResponseRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<VariableUpdateRequestRecord> record) {
    final VariableUpdateRequestRecord value = record.getValue();
    variableRecord.reset();
    variableRecord.setVariables(value.getVariablesBuffer());
    final String resourceTenantId;
    if (value.getTaskId() > 0) {
      final UserTaskRecord userTaskRecord = userTask.getRecord(value.getTaskId());
      if (userTaskRecord == null) {
        writer.adErrorResponse(record.getRequestId(), -1, "用户任务不存在:" + value.getTaskId());
        return;
      }
      resourceTenantId = userTaskRecord.getTenantId();
      variableRecord.setScopId(userTaskRecord.getActivityInstanceId());
    } else if (value.getActivityInstanceId() > 0) {
      final ActivityInstanceRecord activityRecord =
          writer.getRepository().instanceRepository().getRecord(value.getActivityInstanceId());
      if (activityRecord == null) {
        writer.adErrorResponse(
            record.getRequestId(), -1, "活动实例不存在:" + value.getActivityInstanceId());
        return;
      }
      if (activityRecord.getState()
          != com.anyilanxin.orcheng.protocol.business.record.command.activityinstance
              .ActivityInstanceState.ACTIVE) {
        writer.adErrorResponse(
            record.getRequestId(),
            -1,
            "活动实例已非活跃状态:" + activityRecord.getState());
        return;
      }
      resourceTenantId = activityRecord.getTenantId();
      variableRecord.setScopId(value.getActivityInstanceId());
    } else {
      final ProcessInstanceRecord piRecord =
          writer
              .getRepository()
              .processInstanceRepository()
              .getRecord(value.getProcessInstanceId());
      if (piRecord == null) {
        writer.adErrorResponse(
            record.getRequestId(), -1, "流程实例不存在:" + value.getProcessInstanceId());
        return;
      }
      if (piRecord.getState()
          != com.anyilanxin.orcheng.protocol.business.record.command.processinstance
              .ProcessInstanceState.ACTIVATED) {
        writer.adErrorResponse(
            record.getRequestId(), -1, "流程实例已非活跃状态:" + piRecord.getState());
        return;
      }
      resourceTenantId = piRecord.getTenantId();
      variableRecord.setScopId(value.getProcessInstanceId());
    }
    if (value.getVariablesBuffer() != null
        && value.getVariablesBuffer().capacity() > MAX_VARIABLES_PAYLOAD_BYTES) {
      writer.adErrorResponse(
          record.getRequestId(),
          -1,
          "变量载荷超过上限 " + MAX_VARIABLES_PAYLOAD_BYTES + " bytes");
      return;
    }
    try {
      authorization.checkTenantMatch(resourceTenantId, "更新变量");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(
          record.getRequestId(), AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    final Map<String, Object> variables = value.getVariables();
    if (variables.isEmpty()) {
      writer.adErrorResponse(record.getRequestId(), -1, "缺少修改的变量信息 key");
      return;
    }
    // 引擎保留前缀（MI 集合快照/加签展开载荷）拒绝写入：打穿快照会导致批处理游标取元素错位
    final String reserved =
        variables.keySet().stream()
            .filter(VariableBehavior::isReservedName)
            .findFirst()
            .orElse(null);
    if (reserved != null) {
      writer.adErrorResponse(
          record.getRequestId(),
          -1,
          "变量名不允许使用引擎保留前缀 " + VariableBehavior.ENGINE_RESERVED_PREFIX + ": " + reserved);
      return;
    }
    writer.addCommand(
        variableRecord.getScopId(),
        VariableLifeCycle.UPDATE,
        record.getRequestId(),
        variableRecord);
    // 响应结果
    writer.adResponse(
        CommandApiVariableValueLifeCycle.UPDATE_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public CommandApiVariableValueLifeCycle valueLifeCycle() {
    return CommandApiVariableValueLifeCycle.UPDATE_REQUEST;
  }
}
