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
package com.anyilanxin.orcheng.engine.bpmn.command.batch.processor;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.batch.AbstractBatchProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.BatchBehavior;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceBatchRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceBatchState;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.ImmutableUserTaskRepository;

/**
 * 加签整组终止批执行器：活动终止时名下在途任务（原任务+加签任务，行在即在途——终态任务删行天然过滤） 逐个终止，游标=已处理
 * taskId（自排命令在首个任务终止级联之前入队，下轮查询需跳过已发者）。
 *
 * <p>最后一个在途任务终止命令发出后即收尾：batchAfter 回活动 TERMINATED 续终止链（外层引用透传， 流程取消等外层批继续闭环），活动行在其 TERMINATED
 * 事件前始终存在。后加签 AWAITING 下原任务已 COMPLETED 删行，收集时自然跳过（不会被误终止）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BatchTaskTerminateExecutorProcessor extends AbstractBatchProcessor {
  private final ImmutableUserTaskRepository userTask;
  private final BatchBehavior batchBehavior;

  public BatchTaskTerminateExecutorProcessor(final LogEventWriter writer) {
    super(writer);
    final ImmutableBusinessRepository repository = writer.getRepository();
    userTask = repository.userTaskRepository();
    batchBehavior = writer.behavior().batchBehavior();
  }

  @Override
  public ProcessInstanceBatchState valueLifeCycle() {
    return ProcessInstanceBatchState.ACTIVATE_TASK_TERMINATE;
  }

  private record NextInFlight(UserTaskRecord first, boolean hasMore) {}

  @Override
  public void processRecord(final BusinessLogRecord<ProcessInstanceBatchRecord> record) {
    final ProcessInstanceBatchRecord value = record.getValue();
    final NextInFlight next = findNextInFlight(value);
    if (next.first() != null) {
      final UserTaskRecord first = next.first();
      // 任务命令透传外层引用（非本批 id）：若名下任务终止链先于批收尾推进活动终止，
      // 活动 onTerminated 的批回报才能正确指向外层批（本批无行可查）
      writer.addCommand(
          first.getTaskId(),
          UserTaskLifeCycle.TERMINATING,
          record.getRequestId(),
          value.getBatchAfterOperationReference(),
          value.getBatchAfterBatchOperationReference(),
          first);
      if (next.hasMore()) {
        value.setCurrentExecutionId(first.getTaskId());
        writer.addCommand(
            value.getBatchId(),
            ProcessInstanceBatchState.ACTIVATE_TASK_TERMINATE,
            record.getRequestId(),
            value);
        return;
      }
    }
    // 名下在途已清（或本就无在途，如 AWAITING 下原任务已完成）：批终态 + batchAfter 续活动终止链；
    // 活动行已不在说明终止链已先行推进（任务侧携带外层引用），不重复发
    if (activityInstance.getRecord(value.getBatchAfterBusinessId()) != null) {
      writer.addCommand(
          value.getBatchAfterBusinessId(),
          value.getBatchAfterLifeCycle(),
          value.getRequestId(),
          value.getBatchAfterOperationReference(),
          value.getBatchAfterBatchOperationReference(),
          batchBehavior.getBatchAfterRecord(value));
    }
    writer.addEvent(
        record.getKey(), ProcessInstanceBatchState.BATCH_COMPLETED, record.getRequestId(), value);
  }

  /** 仅定位游标之后 taskId 最小的两条在途任务（O(N) 无排序开销）：主体为组活动实例时只收组员（taskId 字段是锚任务非组员）；普通活动收原任务 + 组员关联 */
  private NextInFlight findNextInFlight(final ProcessInstanceBatchRecord value) {
    final long cursor = value.getCurrentExecutionId();
    UserTaskRecord first = null;
    long firstId = Long.MAX_VALUE;
    boolean hasMore = false;
    final ActivityInstanceRecord instance = activityInstance.getRecord(value.getBatchBusinessId());
    final boolean isGroup =
        instance != null
            && instance.getActivityDefinitionType() == BpmnElementType.ADD_SIGN_USER_TASK;
    if (instance != null && instance.getTaskId() > 0 && !isGroup) {
      final UserTaskRecord origin = userTask.getRecord(instance.getTaskId());
      if (origin != null && origin.getTaskId() > cursor) {
        first = origin.copy();
        firstId = first.getTaskId();
      }
    }
    for (final UserTaskRecord task : userTask.getAddSignTasks(value.getBatchBusinessId())) {
      final long taskId = task.getTaskId();
      if (taskId <= cursor) {
        continue;
      }
      if (taskId < firstId) {
        if (first != null) {
          hasMore = true;
        }
        first = task;
        firstId = taskId;
      } else if (taskId > firstId) {
        hasMore = true;
      }
    }
    return new NextInFlight(first, hasMore);
  }
}
