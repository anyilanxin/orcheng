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
package com.anyilanxin.orcheng.engine.query.business.usertask;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.MutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.MutableUserTaskRepository;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;

/**
 * 用户任务分页查询处理器单元测试：验证 completed=false 查活跃列族、completed=true 查历史归档列族与 cursor 截断。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class UserTaskPageProcessorTest {

  private final UserTaskPageProcessor processor = new UserTaskPageProcessor();

  @Test
  void shouldQueryArchivedUserTasksWhenCompletedTrue() {
    final BusinessRepository repo = mock(BusinessRepository.class);
    final MutableHistoryArchiveRepository archive = mock(MutableHistoryArchiveRepository.class);
    final MutableUserTaskRepository active = mock(MutableUserTaskRepository.class);
    when(repo.historyArchiveRepository()).thenReturn(archive);
    when(repo.userTaskRepository()).thenReturn(active);

    doAnswer(
            inv -> {
              final BiFunction<Long, UserTaskRecord, Boolean> cb = inv.getArgument(1);
              if (cb.apply(30L, task(30L, UserTaskState.COMPLETED, "alice"))) {
                if (cb.apply(20L, task(20L, UserTaskState.TERMINATED, "bob"))) {
                  cb.apply(10L, task(10L, UserTaskState.COMPLETED, "alice"));
                }
              }
              return null;
            })
        .when(archive)
        .whileUserTaskReverse(eq(0L), any());

    final UserTaskPageVo page =
        (UserTaskPageVo)
            processor.process(
                repo, new UserTaskQueryVo(1, true, 0L, 1, "COMPLETED", "alice", null, null));

    assertEquals(1, page.rows().size(), "按状态与办理人过滤并限页大小 1");
    assertEquals(30L, page.rows().get(0).id());
    assertEquals(30L, page.nextCursor(), "命中第 2 条符合条件行应返回游标");
    verifyNoInteractions(active);
  }

  @Test
  void shouldQueryActiveUserTasksWhenCompletedFalse() {
    final BusinessRepository repo = mock(BusinessRepository.class);
    final MutableHistoryArchiveRepository archive = mock(MutableHistoryArchiveRepository.class);
    final MutableUserTaskRepository active = mock(MutableUserTaskRepository.class);
    when(repo.historyArchiveRepository()).thenReturn(archive);
    when(repo.userTaskRepository()).thenReturn(active);

    doAnswer(
            inv -> {
              final BiFunction<Long, UserTaskRecord, Boolean> cb = inv.getArgument(1);
              cb.apply(50L, task(50L, UserTaskState.ACTIVE, "alice"));
              return null;
            })
        .when(active)
        .whileRecordReverse(eq(0L), any());

    final UserTaskPageVo page =
        (UserTaskPageVo)
            processor.process(repo, new UserTaskQueryVo(1, false, 0L, 10, null, null, null, null));

    assertEquals(1, page.rows().size());
    assertEquals(50L, page.rows().get(0).id());
    assertNull(page.nextCursor());
    verifyNoInteractions(archive);
  }

  private static UserTaskRecord task(
      final long id, final UserTaskState state, final String assignee) {
    final UserTaskRecord record = new UserTaskRecord();
    record
        .setTaskId(id)
        .setProcessInstanceId(100L)
        .setProcessDefinitionKey("order")
        .setTaskDefinitionKey("Task_Approve")
        .setTaskDefinitionName("审批")
        .setAssignee(assignee)
        .setState(state)
        .setStartTime(1000L)
        .setEndTime(2000L)
        .setTenantId("<default>");
    return record;
  }
}
