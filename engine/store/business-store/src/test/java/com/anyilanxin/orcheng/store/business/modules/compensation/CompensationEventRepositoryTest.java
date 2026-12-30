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
package com.anyilanxin.orcheng.store.business.modules.compensation;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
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
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 真实 RocksDB 补偿订阅仓储测试：LIFO 逆序定位、activityRef 过滤、游标含 seq=0、在途检测、有界分批清理与分片切分。 */
class CompensationEventRepositoryTest {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;
  private CompensationEventRepository compRepo;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("comp-store").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 2));
    repo =
        new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry()).create();
    compRepo = (CompensationEventRepository) repo.compensationEventRepository();
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void lifoOrderCursorWithZeroSeqAndActivityRefFilter() {
    final long s1 = Protocol.encodeShardId(2, 1L);
    final long s2 = Protocol.encodeShardId(2, 2L);
    final long s3 = Protocol.encodeShardId(2, 3L);
    compRepo.save(s1, record(s1, 100L, 100L, "taskA", 0L, CompensationSubscriptionLifeCycle.CREATED));
    compRepo.save(s2, record(s2, 100L, 100L, "taskB", 1L, CompensationSubscriptionLifeCycle.CREATED));
    compRepo.save(s3, record(s3, 100L, 100L, "taskA", 2L, CompensationSubscriptionLifeCycle.CREATED));

    // 从栈顶 LIFO 弹出顺序应为 s3(2) -> s2(1) -> s1(0)
    final Optional<CompensationSubscriptionRecord> first =
        compRepo.findNextCreatedInScope(100L, null, Long.MAX_VALUE);
    assertTrue(first.isPresent());
    assertEquals(s3, first.get().getCompensationSubscriptionId());
    assertEquals(2L, first.get().getCompletionSeq());

    final Optional<CompensationSubscriptionRecord> second =
        compRepo.findNextCreatedInScope(100L, null, 2L);
    assertTrue(second.isPresent());
    assertEquals(s2, second.get().getCompensationSubscriptionId());
    assertEquals(1L, second.get().getCompletionSeq());

    final Optional<CompensationSubscriptionRecord> third =
        compRepo.findNextCreatedInScope(100L, null, 1L);
    assertTrue(third.isPresent());
    assertEquals(s1, third.get().getCompensationSubscriptionId());
    assertEquals(0L, third.get().getCompletionSeq());

    // 游标到达 0（排他）后应无更多记录
    assertTrue(compRepo.findNextCreatedInScope(100L, null, 0L).isEmpty());

    // 按 activityRef 过滤应仅命中 taskA 且按 LIFO 先命中 s3
    final Optional<CompensationSubscriptionRecord> refFirst =
        compRepo.findNextCreatedInScope(100L, "taskA", Long.MAX_VALUE);
    assertTrue(refFirst.isPresent());
    assertEquals(s3, refFirst.get().getCompensationSubscriptionId());

    final Optional<CompensationSubscriptionRecord> refSecond =
        compRepo.findNextCreatedInScope(100L, "taskA", 2L);
    assertTrue(refSecond.isPresent());
    assertEquals(s1, refSecond.get().getCompensationSubscriptionId());
  }

  @Test
  void triggeredLookupRoundTripAndDelete() {
    final long s1 = Protocol.encodeShardId(2, 10L);
    final CompensationSubscriptionRecord rec =
        record(s1, 200L, 201L, "bookHotel", 5L, CompensationSubscriptionLifeCycle.CREATED);
    rec.setVariables(wrapArray(convertToMsgPack(Map.of("amount", 99, "currency", "CNY"))));
    rec.setCancelRollback(true);
    rec.setWaitForCompletion(false);
    compRepo.save(s1, rec);

    assertFalse(compRepo.hasInFlightInScope(201L));

    rec.setState(CompensationSubscriptionLifeCycle.TRIGGERED)
        .setThrowActivityInstanceId(300L)
        .setCompensationActivityInstanceId(400L);
    compRepo.update(s1, rec);

    assertTrue(compRepo.hasInFlightInScope(201L));
    final Optional<CompensationSubscriptionRecord> triggered =
        compRepo.findTriggeredByHandlerActivity(400L);
    assertTrue(triggered.isPresent());
    assertEquals(300L, triggered.get().getThrowActivityInstanceId());
    assertTrue(triggered.get().isCancelRollback());
    assertFalse(triggered.get().isWaitForCompletion());
    assertEquals(99L, triggered.get().getVariables().get("amount"));
    assertEquals("CNY", triggered.get().getVariables().get("currency"));

    // 状态转为 COMPLETED 后 HANDLER_INDEX 须同步移除
    rec.setState(CompensationSubscriptionLifeCycle.COMPLETED);
    compRepo.update(s1, rec);
    assertTrue(compRepo.findTriggeredByHandlerActivity(400L).isEmpty());

    // 重新置回 TRIGGERED 后 delete 同样清理 HANDLER_INDEX
    rec.setState(CompensationSubscriptionLifeCycle.TRIGGERED);
    compRepo.update(s1, rec);
    assertTrue(compRepo.findTriggeredByHandlerActivity(400L).isPresent());
    compRepo.delete(s1);
    assertTrue(compRepo.findTriggeredByHandlerActivity(400L).isEmpty());
    assertFalse(compRepo.hasInFlightInScope(201L));
    assertFalse(compRepo.hasAnyForProcessInstance(200L));
    assertTrue(compRepo.query(s1).isEmpty());
  }

  @Test
  void boundedCleanupChunksAndShardSplit() {
    final long piId = 500L;
    for (int i = 0; i < 120; i++) {
      final long id = Protocol.encodeShardId(2, 100L + i);
      compRepo.save(id, record(id, piId, piId, "miTask", i, CompensationSubscriptionLifeCycle.CREATED));
    }
    final long otherShardId = Protocol.encodeShardId(3, 999L);
    compRepo.save(
        otherShardId,
        record(otherShardId, 600L, 600L, "otherTask", 0, CompensationSubscriptionLifeCycle.CREATED));

    // 有界分批读取 50 条
    final List<CompensationSubscriptionRecord> chunk1 = compRepo.listForProcessInstance(piId, 50);
    assertEquals(50, chunk1.size());
    for (final CompensationSubscriptionRecord r : chunk1) {
      compRepo.delete(r.getCompensationSubscriptionId());
    }
    final List<CompensationSubscriptionRecord> chunk2 = compRepo.listForProcessInstance(piId, 50);
    assertEquals(50, chunk2.size());
    for (final CompensationSubscriptionRecord r : chunk2) {
      compRepo.delete(r.getCompensationSubscriptionId());
    }
    final List<CompensationSubscriptionRecord> chunk3 = compRepo.listForProcessInstance(piId, 50);
    assertEquals(20, chunk3.size());

    // splitLocalFamilyData 仅导出 shard 2（剩余 20 条 × 3 列族 = 60 条 KV）
    final AtomicInteger kvCount = new AtomicInteger();
    compRepo.splitLocalFamilyData(
        2,
        (k, v) -> {
          kvCount.incrementAndGet();
          return true;
        });
    assertEquals(60, kvCount.get());
  }

  private static CompensationSubscriptionRecord record(
      final long subId,
      final long piId,
      final long scopeId,
      final String activityKey,
      final long seq,
      final CompensationSubscriptionLifeCycle state) {
    return new CompensationSubscriptionRecord()
        .setCompensationSubscriptionId(subId)
        .setProcessInstanceId(piId)
        .setProcessDefinitionId(10L)
        .setProcessDefinitionKey("comp-proc")
        .setScopeActivityInstanceId(scopeId)
        .setCompensableActivityInstanceId(subId + 10_000L)
        .setCompensableActivityDefinitionKey(activityKey)
        .setCompensationHandlerId("handler_" + activityKey)
        .setHandlerType(CompensationHandlerType.BOUNDARY_HANDLER)
        .setThrowActivityInstanceId(-1L)
        .setCompensationActivityInstanceId(-1L)
        .setCompletionSeq(seq)
        .setWaitForCompletion(true)
        .setCancelRollback(false)
        .setTenantId("t1")
        .setState(state);
  }
}
