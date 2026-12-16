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
package com.anyilanxin.orcheng.cluster.dispatch.commandapi.admin.processor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.admin.query.AdminDispatchQueryRequestRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.commandapi.admin.query.AdminDispatchQueryResponseRecord;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 管理面查询注册表不双填回归：SQLite 版 getNodeOrdinalMeta 已把成员行预填进内嵌数组（Applying 回写链路依赖），copyInto 整帧拷贝后处理器不得再逐行追加——
 * 曾双填致节点注册表查询结果翻倍（3 节点返 6，webapp 节点卡与副本统计全翻倍）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
@SuppressWarnings("unchecked")
class AdminQueryApiProcessorRegistryTest {
  @TempDir Path directory;

  @Test
  void registryRowsAreNotDoubleFilledIntoResponse() throws Exception {
    try (var store = SqliteAdminStore.open(directory)) {
      final var writer = mock(LogEventWriter.class);
      when(writer.getRepository()).thenReturn(store);
      final AdminDispatchQueryResponseRecord[] captured = new AdminDispatchQueryResponseRecord[1];
      doAnswer(
              inv -> {
                captured[0] = (AdminDispatchQueryResponseRecord) inv.getArgument(2);
                return null;
              })
          .when(writer)
          .adResponse(any(), anyLong(), any());

      // 种子：meta 单行 + 三成员注册行（applied 单成员落账路径）
      final var repository = store.nodeOrdinalRepository();
      repository.save(
          new NodeOrdinalMetaRecord().setVersion(1).setCreateTime(0L).setUpdateTime(0L)
              .setMaxNodeOrdinal(0));
      for (int i = 1; i <= 3; i++) {
        repository.applied(
            new NodeOrdinalRecord().setMemberId("broker@broker" + i).setNodeOrdinal(i));
      }

      final var processor = new AdminQueryApiProcessor(writer);
      final AdminLogRecord record = mock(AdminLogRecord.class);
      when(record.getRequestId()).thenReturn(1L);
      when(record.getValue()).thenReturn(new AdminDispatchQueryRequestRecord());
      processor.processRecord(record);

      final var ordinals = captured[0].getNodeOrdinalMeta().getNodeOrdinals();
      assertEquals(3, ordinals.size(), "注册表条数必须等于成员行数（不得双填）");
      final Set<String> members = new LinkedHashSet<>();
      ordinals.forEach(row -> members.add(row.getMemberId()));
      assertEquals(Set.of("broker@broker1", "broker@broker2", "broker@broker3"), members);
    }
  }
}
