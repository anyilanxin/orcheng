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
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.variable.remove.VariableRemoveRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.variable.remove.VariableRemoveResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.variable.VariableLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.variable.CommandApiVariableValueLifeCycle;
import java.util.HashMap;
import java.util.Map;

/**
 * 变量删除 API 处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class VariableRemoveApiProcessor
    extends VariableApiAbstractProcessor<VariableRemoveRequestRecord> {
  final LogEventWriter writer;
  private final AuthorizationHandler authorization;
  private final VariableRecord variableRecord;
  private final VariableRemoveResponseRecord response;

  public VariableRemoveApiProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    authorization = new AuthorizationHandler(writer);
    response = new VariableRemoveResponseRecord();
    variableRecord = new VariableRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<VariableRemoveRequestRecord> record) {
    final VariableRemoveRequestRecord value = record.getValue();
    variableRecord.reset();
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
      resourceTenantId = piRecord.getTenantId();
      variableRecord.setScopId(value.getProcessInstanceId());
    }
    try {
      authorization.checkTenantMatch(resourceTenantId, "删除变量");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(
          record.getRequestId(), AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    if (value.isRemoveAll()) {
      // 整删作用域含引擎保留变量（MI 集合快照/加签展开载荷）时拒绝：删掉快照会打断批处理/串行链取元素
      final boolean hasReserved =
          variable
              .getRecord(variableRecord.getScopId())
              .map(
                  existing ->
                      existing.getVariables().keySet().stream()
                          .anyMatch(VariableBehavior::isReservedName))
              .orElse(false);
      if (hasReserved) {
        writer.adErrorResponse(
            record.getRequestId(),
            -1,
            "作用域存在引擎保留变量，不允许整删（变量名前缀 " + VariableBehavior.ENGINE_RESERVED_PREFIX + "）");
        return;
      }
      variableRecord.setVariables(new HashMap<>());
    } else {
      if (value.getRemoveVariable().isEmpty()) {
        writer.adErrorResponse(record.getRequestId(), -1, "缺少需要删除的变量 key");
        return;
      }
      final String reserved =
          value.getRemoveVariable().stream()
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
      final Map<String, Object> variables = new HashMap<>();
      for (final String key : value.getRemoveVariable()) {
        variables.put(key, "");
      }
      variableRecord.setVariables(variables);
    }
    writer.addCommand(
        variableRecord.getScopId(),
        VariableLifeCycle.REMOVE,
        record.getRequestId(),
        variableRecord);
    // 响应结果
    writer.adResponse(
        CommandApiVariableValueLifeCycle.DELETE_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public CommandApiVariableValueLifeCycle valueLifeCycle() {
    return CommandApiVariableValueLifeCycle.DELETE_REQUEST;
  }
}
