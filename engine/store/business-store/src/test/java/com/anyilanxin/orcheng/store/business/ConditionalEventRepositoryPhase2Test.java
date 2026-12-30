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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 2 全局条件开始事件订阅 RocksDB 仓储与游标索引测试。 */
class ConditionalEventRepositoryPhase2Test {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cond-store-p2").toString(),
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
  void globalStartSubscriptionsSupportDistributeAppliersTenantFilterAndCursorScan() {
    final long sub1 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 1L);
    final long sub2 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 2L);
    final long sub3 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 3L);
    final long subOtherTenant = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 4L);

    applyStartSub(sub1, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED, "t1", "defA", "=x > 1");
    applyStartSub(sub2, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED, "t1", "defB", "=x > 2");
    applyStartSub(sub3, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED, "t1", "defA", "=x > 3");
    applyStartSub(
        subOtherTenant, ConditionalSubscriptionLifeCycle.CREATED, "t2", "defA", "=x > 0");

    // 租户全量游标扫描
    final List<Long> allT1 = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalAfter(
            "t1",
            "",
            0L,
            r -> {
              allT1.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub1, sub2, sub3), allT1);

    // 排他游标续扫
    final List<Long> afterSub1 = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalAfter(
            "t1",
            "",
            sub1,
            r -> {
              afterSub1.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub2, sub3), afterSub1);

    // 按租户 + processDefinitionKey 精确过滤与游标续扫
    final List<Long> defAAll = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalByTenantAndProcessDefinitionKey(
            "t1",
            "defA",
            r -> {
              defAAll.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub1, sub3), defAAll);

    final List<Long> defAAfterSub1 = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalAfter(
            "t1",
            "defA",
            sub1,
            r -> {
              defAAfterSub1.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub3), defAAfterSub1);

    // 分布式取消精准删除主表与双索引
    applyStartSub(sub1, ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED, "t1", "defA", "=x > 1");
    assertTrue(repo.conditionalEventRepository().query(sub1).isEmpty());

    final List<Long> remainingT1 = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalAfter(
            "t1",
            "",
            0L,
            r -> {
              remainingT1.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub2, sub3), remainingT1);

    final List<Long> remainingDefA = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorStartConditionalByTenantAndProcessDefinitionKey(
            "t1",
            "defA",
            r -> {
              remainingDefA.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(sub3), remainingDefA);

    // t2 不受影响
    assertTrue(repo.conditionalEventRepository().query(subOtherTenant).isPresent());
  }

  private void applyStartSub(
      final long id,
      final ConditionalSubscriptionLifeCycle lc,
      final String tenantId,
      final String defKey,
      final String expr) {
    final ConditionalSubscriptionRecord rec =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(id)
            .setSubscriptionType(ConditionalSubscriptionType.PROCESS_START_EVENT)
            .setInterrupting(true)
            .setLastEvaluated(false)
            .setProcessDefinitionId(100L)
            .setProcessDefinitionKey(defKey)
            .setActivityDefinitionKey("startCond")
            .setConditionExpression(expr)
            .setTenantId(tenantId);
    repo.getAppliers().applyState(id, lc.getValueType(), lc, rec);
  }
}
