/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.sink.rdbms.write;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.sink.rdbms.mapper.Dialect;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import com.anyilanxin.orcheng.sink.rdbms.model.ActivityInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessInstanceDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.TimerDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskCandidateDbModel;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Test;

class BatchFlusherTest {

  @Test
  void shouldGroupChangesByPhaseThenTable() {
    final List<String> calls = new ArrayList<>();
    final Map<Class<?>, Object> mapperCache = new ConcurrentHashMap<>();
    final var session =
        (SqlSession)
            Proxy.newProxyInstance(
                SqlSession.class.getClassLoader(),
                new Class<?>[] {SqlSession.class},
                (proxy, method, args) -> {
                  if ("getMapper".equals(method.getName())) {
                    final var iface = (Class<?>) args[0];
                    return mapperCache.computeIfAbsent(
                        iface,
                        key ->
                            Proxy.newProxyInstance(
                                key.getClassLoader(),
                                new Class<?>[] {key},
                                (mProxy, mMethod, mArgs) -> {
                                  calls.add(key.getSimpleName() + "." + mMethod.getName());
                                  return 1;
                                }));
                  }
                  return null;
                });

    final var changes =
        List.of(
            RowChange.insert(Tables.PROCESS_INSTANCE, List.of(1L), new ProcessInstanceDbModel()),
            RowChange.insert(Tables.TIMER, List.of(10L), new TimerDbModel()),
            RowChange.update(Tables.PROCESS_INSTANCE, List.of(1L), new ProcessInstanceDbModel()),
            RowChange.deleteByColumn(Tables.TIMER, "process_instance_id", 1L),
            RowChange.insert(Tables.ACTIVITY_INSTANCE, List.of(100L), new ActivityInstanceDbModel()),
            RowChange.deleteByColumn(Tables.USER_TASK_CANDIDATE, "task_id", 7L),
            RowChange.insert(
                Tables.USER_TASK_CANDIDATE, List.of(7L, "USER", "alice"), new UserTaskCandidateDbModel()),
            RowChange.update(Tables.TIMER, List.of(10L), new TimerDbModel()),
            RowChange.insert(Tables.TIMER, List.of(11L), new TimerDbModel()),
            RowChange.update(Tables.PROCESS_INSTANCE, List.of(2L), new ProcessInstanceDbModel()),
            RowChange.insert(Tables.PROCESS_INSTANCE, List.of(2L), new ProcessInstanceDbModel()),
            RowChange.deleteByColumn(Tables.PROCESS_INSTANCE, "process_instance_id", 1L),
            RowChange.deleteByColumn(Tables.TIMER, "process_instance_id", 2L));

    final int count = new BatchFlusher().enqueue(session, changes);

    assertThat(count).isEqualTo(changes.size());
    assertThat(calls)
        .containsExactly(
            // Phase 1: task_id candidate deletes
            "UserTaskCandidateMapper.cleanupByTask",
            // Phase 2: INSERTs grouped by table
            "ProcessInstanceMapper.insert",
            "ProcessInstanceMapper.insert",
            "TimerMapper.insert",
            "TimerMapper.insert",
            "ActivityInstanceMapper.insert",
            "UserTaskCandidateMapper.insert",
            // Phase 3: UPDATEs grouped by table
            "ProcessInstanceMapper.update",
            "ProcessInstanceMapper.update",
            "TimerMapper.update",
            // Phase 4: history deletes grouped by table
            "TimerMapper.cleanupHistory",
            "TimerMapper.cleanupHistory",
            "ProcessInstanceMapper.cleanupHistory");
  }

  @Test
  void shouldUseUpdateBatchForMultiRowPostgresUpdates() {
    final List<String> calls = new ArrayList<>();
    final Map<Class<?>, Object> mapperCache = new ConcurrentHashMap<>();
    final var session =
        (SqlSession)
            Proxy.newProxyInstance(
                SqlSession.class.getClassLoader(),
                new Class<?>[] {SqlSession.class},
                (proxy, method, args) -> {
                  if ("getMapper".equals(method.getName())) {
                    final var iface = (Class<?>) args[0];
                    return mapperCache.computeIfAbsent(
                        iface,
                        key ->
                            Proxy.newProxyInstance(
                                key.getClassLoader(),
                                new Class<?>[] {key},
                                (mProxy, mMethod, mArgs) -> {
                                  calls.add(key.getSimpleName() + "." + mMethod.getName());
                                  return 1;
                                }));
                  }
                  return null;
                });

    final var changes =
        List.of(
            RowChange.update(Tables.PROCESS_INSTANCE, List.of(1L), new ProcessInstanceDbModel()),
            RowChange.update(Tables.PROCESS_INSTANCE, List.of(2L), new ProcessInstanceDbModel()),
            RowChange.update(Tables.TIMER, List.of(10L), new TimerDbModel()));

    final int count = new BatchFlusher().enqueue(session, changes, Dialect.POSTGRESQL);

    assertThat(count).isEqualTo(3);
    assertThat(calls).containsExactly("ProcessInstanceMapper.updateBatch", "TimerMapper.update");
  }
}
