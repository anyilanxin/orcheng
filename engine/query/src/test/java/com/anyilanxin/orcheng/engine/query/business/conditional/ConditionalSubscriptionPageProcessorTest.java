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
package com.anyilanxin.orcheng.engine.query.business.conditional;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 3 真实 RocksDB 条件订阅分页查询测试。 */
class ConditionalSubscriptionPageProcessorTest {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;
  private final ConditionalSubscriptionPageProcessor processor =
      new ConditionalSubscriptionPageProcessor();

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cond-query").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    repo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void queriesGlobalStartAndLocalActivitySubscriptionsWithCursorAndFilters() {
    assertEquals(QueryTypes.CONDITIONAL_SUBSCRIPTION_PAGE, processor.type());

    final long g1 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 10L);
    final long g2 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 20L);
    save(g1, ConditionalSubscriptionType.PROCESS_START_EVENT, true, false, "procA", "t1", "=x > 1");
    save(g2, ConditionalSubscriptionType.PROCESS_START_EVENT, true, false, "procB", "t2", "=y > 2");

    final var startPage =
        (ConditionalSubscriptionPageVo)
            processor.process(
                repo, new ConditionalSubscriptionQueryVo(1, true, 0, 10, null, "procA", "t1"));
    assertEquals(List.of(g1), startPage.rows().stream().map(ConditionalSubscriptionPageVo.Row::id).toList());
    assertEquals("=x > 1", startPage.rows().getFirst().conditionExpression());
    assertTrue(startPage.rows().getFirst().interrupting());
    assertFalse(startPage.rows().getFirst().lastEvaluated());
    assertNull(startPage.nextCursor());

    final long l1 = Protocol.encodeShardId(2, 30L);
    final long l2 = Protocol.encodeShardId(2, 40L);
    final long l3 = Protocol.encodeShardId(2, 50L);
    save(l1, ConditionalSubscriptionType.ACTIVITY, true, false, "procA", "t1", "=a == 1");
    save(l2, ConditionalSubscriptionType.BOUNDARY_EVENT, false, true, "procA", "t1", "=b == 2");
    save(l3, ConditionalSubscriptionType.EVENT_SUB_PROCESS, false, true, "procA", "t1", "=c == 3");

    final var page1 =
        (ConditionalSubscriptionPageVo)
            processor.process(
                repo, new ConditionalSubscriptionQueryVo(2, false, 0, 2, null, "procA", "t1"));
    assertEquals(
        List.of(l3, l2), page1.rows().stream().map(ConditionalSubscriptionPageVo.Row::id).toList());
    assertEquals(l2, page1.nextCursor());
    assertTrue(page1.rows().getFirst().lastEvaluated());
    assertFalse(page1.rows().getFirst().interrupting());
    assertEquals("EVENT_SUB_PROCESS", page1.rows().getFirst().subscriptionType());

    final var page2 =
        (ConditionalSubscriptionPageVo)
            processor.process(
                repo, new ConditionalSubscriptionQueryVo(2, false, l2, 2, null, "procA", "t1"));
    assertEquals(List.of(l1), page2.rows().stream().map(ConditionalSubscriptionPageVo.Row::id).toList());
    assertNull(page2.nextCursor());

    final var filtered =
        (ConditionalSubscriptionPageVo)
            processor.process(
                repo,
                new ConditionalSubscriptionQueryVo(
                    2, false, 0, 10, "BOUNDARY_EVENT", "procA", "t1"));
    assertEquals(
        List.of(l2), filtered.rows().stream().map(ConditionalSubscriptionPageVo.Row::id).toList());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new ConditionalSubscriptionQueryVo(1, true, 0, -1, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new ConditionalSubscriptionQueryVo(1, true, 0, 201, null, null, null)));
  }

  private void save(
      final long id,
      final ConditionalSubscriptionType type,
      final boolean interrupting,
      final boolean lastEvaluated,
      final String defKey,
      final String tenantId,
      final String expr) {
    final ConditionalSubscriptionRecord rec =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(id)
            .setSubscriptionType(type)
            .setInterrupting(interrupting)
            .setLastEvaluated(lastEvaluated)
            .setProcessDefinitionId(100L)
            .setProcessDefinitionKey(defKey)
            .setProcessInstanceId(200L)
            .setActivityInstanceId(300L)
            .setActivityDefinitionKey("condNode")
            .setConditionExpression(expr)
            .setTenantId(tenantId);
    repo.conditionalEventRepository().save(id, rec);
  }
}
