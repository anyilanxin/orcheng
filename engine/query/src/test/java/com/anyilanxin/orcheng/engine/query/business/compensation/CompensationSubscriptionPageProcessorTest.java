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
package com.anyilanxin.orcheng.engine.query.business.compensation;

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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationHandlerType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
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

/** 真实 RocksDB 补偿订阅分页查询测试。 */
class CompensationSubscriptionPageProcessorTest {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;
  private final CompensationSubscriptionPageProcessor processor =
      new CompensationSubscriptionPageProcessor();

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("comp-query").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 2));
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
  void queriesCompensationSubscriptionsWithCursorAndFilters() {
    assertEquals(QueryTypes.COMPENSATION_SUBSCRIPTION_PAGE, processor.type());

    final long id1 = Protocol.encodeShardId(2, 10L);
    final long id2 = Protocol.encodeShardId(2, 20L);
    final long id3 = Protocol.encodeShardId(2, 30L);
    save(id1, 100L, 100L, "bookHotel", CompensationHandlerType.BOUNDARY_HANDLER, 0L, true, "t1");
    save(
        id2,
        100L,
        101L,
        "subProc",
        CompensationHandlerType.EVENT_SUB_PROCESS,
        1L,
        false,
        "t1");
    save(
        id3,
        200L,
        200L,
        "reserveCar",
        CompensationHandlerType.DEFAULT_SUB_PROCESS,
        0L,
        true,
        "t2");

    final var page1 =
        (CompensationSubscriptionPageVo)
            processor.process(
                repo, new CompensationSubscriptionQueryVo(2, 0, 1, 100L, 0L, null, null, "t1"));
    assertEquals(
        List.of(id2), page1.rows().stream().map(CompensationSubscriptionPageVo.Row::id).toList());
    assertEquals(id2, page1.nextCursor());
    assertEquals("EVENT_SUB_PROCESS", page1.rows().getFirst().handlerType());
    assertFalse(page1.rows().getFirst().waitForCompletion());

    final var page2 =
        (CompensationSubscriptionPageVo)
            processor.process(
                repo, new CompensationSubscriptionQueryVo(2, id2, 1, 100L, 0L, null, null, "t1"));
    assertEquals(
        List.of(id1), page2.rows().stream().map(CompensationSubscriptionPageVo.Row::id).toList());
    assertNull(page2.nextCursor());
    assertTrue(page2.rows().getFirst().waitForCompletion());

    final var filtered =
        (CompensationSubscriptionPageVo)
            processor.process(
                repo,
                new CompensationSubscriptionQueryVo(
                    2, 0, 10, 0L, 200L, "reserveCar", "DEFAULT_SUB_PROCESS", "t2"));
    assertEquals(
        List.of(id3),
        filtered.rows().stream().map(CompensationSubscriptionPageVo.Row::id).toList());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new CompensationSubscriptionQueryVo(2, 0, -1, 0L, 0L, null, null, null)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            processor.process(
                repo, new CompensationSubscriptionQueryVo(2, 0, 201, 0L, 0L, null, null, null)));
  }

  private void save(
      final long id,
      final long piId,
      final long scopeId,
      final String activityKey,
      final CompensationHandlerType handlerType,
      final long seq,
      final boolean waitForCompletion,
      final String tenantId) {
    final CompensationSubscriptionRecord rec =
        new CompensationSubscriptionRecord()
            .setCompensationSubscriptionId(id)
            .setProcessInstanceId(piId)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("comp-proc")
            .setScopeActivityInstanceId(scopeId)
            .setCompensableActivityInstanceId(id + 1000L)
            .setCompensableActivityDefinitionKey(activityKey)
            .setCompensationHandlerId("handler_" + activityKey)
            .setHandlerType(handlerType)
            .setCompletionSeq(seq)
            .setWaitForCompletion(waitForCompletion)
            .setState(CompensationSubscriptionLifeCycle.CREATED)
            .setTenantId(tenantId);
    repo.compensationEventRepository().save(id, rec);
  }
}
