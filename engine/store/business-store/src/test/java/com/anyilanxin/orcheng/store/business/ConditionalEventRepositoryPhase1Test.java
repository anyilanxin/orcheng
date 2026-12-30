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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

/** Phase 1 条件订阅 RocksDB 仓储与 Applier 往返测试。 */
class ConditionalEventRepositoryPhase1Test {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cond-store").toString(),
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
  void appliersPersistUpdateLastEvaluatedAndDeleteIndexesCleanly() {
    final long piId = Protocol.encodeShardId(2, 10L);
    final long actId = Protocol.encodeShardId(2, 20L);
    final long subId = Protocol.encodeShardId(2, 30L);

    assertFalse(repo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));

    final ConditionalSubscriptionRecord rec =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(subId)
            .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
            .setInterrupting(false)
            .setLastEvaluated(false)
            .setProcessDefinitionId(1L)
            .setProcessDefinitionKey("cond-proc")
            .setProcessInstanceId(piId)
            .setActivityInstanceId(actId)
            .setActivityDefinitionKey("bNonInt")
            .setConditionExpression("=flag == true")
            .setTenantId("t1");

    repo.getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.CREATED.getValueType(),
            ConditionalSubscriptionLifeCycle.CREATED,
            rec);
    assertTrue(repo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));
    assertTrue(repo.conditionalEventRepository().query(subId).isPresent());
    assertFalse(repo.conditionalEventRepository().query(subId).get().isLastEvaluated());

    final List<Long> byPi = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorByProcessInstanceId(
            piId,
            r -> {
              byPi.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(subId), byPi);

    final List<Long> byAct = new ArrayList<>();
    repo.conditionalEventRepository()
        .visitorByActivityInstanceId(
            actId,
            r -> {
              byAct.add(r.getConditionalSubscriptionId());
              return true;
            });
    assertEquals(List.of(subId), byAct);

    // 更新 lastEvaluated=true
    rec.setLastEvaluated(true);
    repo.getAppliers()
        .applyState(subId, ConditionalSubscriptionLifeCycle.UPDATED.getValueType(), ConditionalSubscriptionLifeCycle.UPDATED, rec);
    assertTrue(repo.conditionalEventRepository().query(subId).get().isLastEvaluated());

    // 取消删除主表与双索引
    repo.getAppliers()
        .applyState(subId, ConditionalSubscriptionLifeCycle.CANCELED.getValueType(), ConditionalSubscriptionLifeCycle.CANCELED, rec);
    assertFalse(repo.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));
    assertTrue(repo.conditionalEventRepository().query(subId).isEmpty());
  }
}
