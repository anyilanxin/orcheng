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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.StartEventType;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionEntity;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 2 真实 RocksDB 测试：同节点多同类子订阅并存、精确单条删除、{@code StarterEventEntity} 往返与分片迁移。 */
class MultipleEventsStorePhase2Test {
  private static final int SHARD_1 = 2;
  private static final long PI_ID = Protocol.encodeShardId(SHARD_1, 100L);
  private static final long AI_ID = Protocol.encodeShardId(SHARD_1, 200L);

  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repo;

  @BeforeEach
  void setUp() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("multi-store-p2").toString(),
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
    }
  }

  @Test
  void storesCoexistingMultipleSubscriptionsPerNodeAndDeletesIndividually() {
    final long m0 = Protocol.encodeShardId(SHARD_1, 1001L);
    final long m1 = Protocol.encodeShardId(SHARD_1, 1002L);
    repo.messageEventRepository()
        .save(
            m0,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(m0)
                .setMessageName("msgA")
                .setCorrelationKey("k1")
                .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(0));
    repo.messageEventRepository()
        .save(
            m1,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(m1)
                .setMessageName("msgB")
                .setCorrelationKey("k1")
                .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(1));

    final List<Integer> msgIndices = new ArrayList<>();
    repo.messageEventRepository()
        .visitorActivityMessageByActivityInstanceId(
            AI_ID,
            r -> {
              msgIndices.add(r.getEventDefinitionIndex());
              return true;
            });
    assertEquals(List.of(0, 1), msgIndices);

    repo.messageEventRepository().delete(m0);
    assertTrue(repo.messageEventRepository().query(m0).isEmpty());
    assertEquals(1, repo.messageEventRepository().query(m1).orElseThrow().getEventDefinitionIndex());

    final long s0 = Protocol.encodeShardId(SHARD_1, 2001L);
    final long s1 = Protocol.encodeShardId(SHARD_1, 2002L);
    repo.signalEventRepository()
        .save(
            s0,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(s0)
                .setSignalName("sigA")
                .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(2));
    repo.signalEventRepository()
        .save(
            s1,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(s1)
                .setSignalName("sigB")
                .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(3));
    repo.signalEventRepository().delete(s0);
    assertTrue(repo.signalEventRepository().query(s0).isEmpty());
    assertEquals(3, repo.signalEventRepository().query(s1).orElseThrow().getEventDefinitionIndex());

    final long t0 = Protocol.encodeShardId(SHARD_1, 3001L);
    final long t1 = Protocol.encodeShardId(SHARD_1, 3002L);
    repo.timerEventRepository()
        .save(
            t0,
            new TimerEventRecord()
                .setTimerId(t0)
                .setProcessDefinitionKey("p1")
                .setDueDate(1000L)
                .setTimerElementType(TimerElementType.BOUNDARY_EVENT)
                .setState(TimerState.CREATED)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(4));
    repo.timerEventRepository()
        .save(
            t1,
            new TimerEventRecord()
                .setTimerId(t1)
                .setProcessDefinitionKey("p1")
                .setDueDate(2000L)
                .setTimerElementType(TimerElementType.BOUNDARY_EVENT)
                .setState(TimerState.CREATED)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setEventDefinitionIndex(5));
    repo.timerEventRepository().delete(t0);
    assertEquals(5, repo.timerEventRepository().query(t1).getEventDefinitionIndex());

    final long c0 = Protocol.encodeShardId(SHARD_1, 4001L);
    final long c1 = Protocol.encodeShardId(SHARD_1, 4002L);
    repo.conditionalEventRepository()
        .save(
            c0,
            new ConditionalSubscriptionRecord()
                .setConditionalSubscriptionId(c0)
                .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setConditionExpression("=a == 1")
                .setEventDefinitionIndex(6));
    repo.conditionalEventRepository()
        .save(
            c1,
            new ConditionalSubscriptionRecord()
                .setConditionalSubscriptionId(c1)
                .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
                .setProcessInstanceId(PI_ID)
                .setActivityInstanceId(AI_ID)
                .setActivityDefinitionKey("bMulti")
                .setConditionExpression("=b == 2")
                .setEventDefinitionIndex(7));
    repo.conditionalEventRepository().delete(c0);
    assertEquals(
        7, repo.conditionalEventRepository().query(c1).orElseThrow().getEventDefinitionIndex());

    // 分片迁移数据导出包含剩余 4 类订阅及其全部二级索引（每条主行 + 2 条二级索引 = 3 条/类 × 4 类 = 12）
    final int[] visitedCount = {0};
    final ShardDataSplit.DataVisitor visitor =
        (k, v) -> {
          visitedCount[0]++;
          return true;
        };
    ((RockShardDataSplit) repo.messageEventRepository()).splitLocalFamilyData(SHARD_1, visitor);
    ((RockShardDataSplit) repo.signalEventRepository()).splitLocalFamilyData(SHARD_1, visitor);
    ((RockShardDataSplit) repo.timerEventRepository()).splitLocalFamilyData(SHARD_1, visitor);
    ((RockShardDataSplit) repo.conditionalEventRepository()).splitLocalFamilyData(SHARD_1, visitor);
    assertEquals(12, visitedCount[0]);
  }

  @Test
  void roundTripsStarterEventEntityWithEventDefinitionIndex() {
    final ProcessDefinitionRecord src =
        new ProcessDefinitionRecord()
            .setProcessDefinitionId(77L)
            .setProcessDefinitionKey("pMulti");
    src.starterEvents()
        .add()
        .setStartEventId(10L)
        .setStartEventName("m1")
        .setActivityDefinitionKey("sMulti")
        .setType(StartEventType.MESSAGE)
        .setEventDefinitionIndex(0);
    src.starterEvents()
        .add()
        .setStartEventId(11L)
        .setStartEventName("s1")
        .setActivityDefinitionKey("sMulti")
        .setType(StartEventType.SIGNAL)
        .setEventDefinitionIndex(2);

    final ProcessDefinitionEntity entity = new ProcessDefinitionEntity();
    entity.wrap(src);
    assertEquals(2, entity.getStarterEvents().size());
    assertEquals(0, entity.getStarterEvents().get(0).getEventDefinitionIndex());
    assertEquals(2, entity.getStarterEvents().get(1).getEventDefinitionIndex());

    final ProcessDefinitionRecord out = entity.unwrap(new ProcessDefinitionRecord());
    assertEquals(0, out.starterEvents().get(0).getEventDefinitionIndex());
    assertEquals(2, out.starterEvents().get(1).getEventDefinitionIndex());
  }
}
