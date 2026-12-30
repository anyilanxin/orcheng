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
package com.anyilanxin.orcheng.store.business;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@code MessageEventRepository#delete(long)} 回归测试（修复漏删定义索引与未重 wrap 复用 key buffer 双缺陷）。 */
class MessageEventRepositoryDeleteTest {
  @TempDir Path tempDir;

  private KvStore db;

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void shouldDeleteAllStartEventIndexesEvenAfterBufferReusedByAnotherTenantAndMessage() {
    final var repo = repository().messageEventRepository();
    final long subId1 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 1L);
    final long subId2 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 2L);

    repo.save(
        subId1,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId1)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("tenant-a")
            .setMessageName("msg-order-created")
            .setProcessDefinitionKey("proc-a"));
    // 保存第二条记录污染仓储内部复用 buffer (tenantIdDbKey / messageNameDbKey)
    repo.save(
        subId2,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId2)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("tenant-b")
            .setMessageName("msg-payment-paid")
            .setProcessDefinitionKey("proc-b"));

    // 删除第一条
    repo.delete(subId1);

    assertTrue(repo.query(subId1).isEmpty());
    // 1) 主关联索引 (tenant-a, msg-order-created) 必须已删除
    assertNull(repo.correlationStartMessage("msg-order-created", "tenant-a"));
    // 2) 定义关联索引 (tenant-a, proc-a) 必须已删除
    final List<Long> defMatches = new ArrayList<>();
    repo.visitorStartMessageByTenantAndProcessDefinitionKey(
        "tenant-a",
        "proc-a",
        rec -> {
          defMatches.add(rec.getMessageSubscriptionId());
          return true;
        });
    assertEquals(List.of(), defMatches);
    // 3) 第二条记录及其全部索引必须完好无损
    assertTrue(repo.query(subId2).isPresent());
    assertNotNull(repo.correlationStartMessage("msg-payment-paid", "tenant-b"));
    final List<Long> def2Matches = new ArrayList<>();
    repo.visitorStartMessageByTenantAndProcessDefinitionKey(
        "tenant-b",
        "proc-b",
        rec -> {
          def2Matches.add(rec.getMessageSubscriptionId());
          return true;
        });
    assertEquals(List.of(subId2), def2Matches);
  }

  @Test
  void shouldDeleteAllActivityMessageIndexesEvenAfterBufferReusedByAnotherTenantAndMessage() {
    final var repo = repository().messageEventRepository();
    final long subId1 = Protocol.encodeShardId(2, 101L);
    final long subId2 = Protocol.encodeShardId(2, 102L);

    repo.save(
        subId1,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId1)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("tenant-a")
            .setMessageName("msg-a")
            .setCorrelationKey("corr-1")
            .setActivityInstanceId(1001L));
    repo.save(
        subId2,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId2)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("tenant-b")
            .setMessageName("msg-b")
            .setCorrelationKey("corr-2")
            .setActivityInstanceId(1002L));

    repo.delete(subId1);

    assertTrue(repo.query(subId1).isEmpty());
    assertNull(repo.correlationMessage("msg-a", "corr-1", "tenant-a"));
    final List<Long> act1 = new ArrayList<>();
    repo.visitorActivityMessageByActivityInstanceId(
        1001L,
        rec -> {
          act1.add(rec.getMessageSubscriptionId());
          return true;
        });
    assertEquals(List.of(), act1);

    // 第二条记录不受影响
    assertTrue(repo.query(subId2).isPresent());
    assertNotNull(repo.correlationMessage("msg-b", "corr-2", "tenant-b"));
    final List<Long> act2 = new ArrayList<>();
    repo.visitorActivityMessageByActivityInstanceId(
        1002L,
        rec -> {
          act2.add(rec.getMessageSubscriptionId());
          return true;
        });
    assertEquals(List.of(subId2), act2);
  }

  private RocksdbBusinessRepository repository() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }
}
