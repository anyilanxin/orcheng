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
package com.anyilanxin.orcheng.engine.bpmn.command;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalEvaluateLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 3 多分区同步、Raft wire 重放确定性、splitLocalFamilyData 迁移与无订阅零开销验证。 */
class ConditionalEventsPhase3Test {
  @TempDir Path tempDir;

  private KvStore db1;
  private KvStore db2;
  private BusinessRepository repo1;
  private BusinessRepository repo2;

  @BeforeEach
  void setUp() {
    db1 = openDb("p3-node1", 1);
    db2 = openDb("p3-node2", 2);
    repo1 = createRepo(db1, 1);
    repo2 = createRepo(db2, 2);
  }

  @AfterEach
  void tearDown() throws Exception {
    if (db1 != null) {
      db1.close();
      db1 = null;
    }
    if (db2 != null) {
      db2.close();
      db2 = null;
    }
  }

  @Test
  void globalStartSubscriptionReplicatesAcrossPartitionsDeterministically() {
    final long subId = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 77L);
    final ConditionalSubscriptionRecord rec =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(subId)
            .setSubscriptionType(ConditionalSubscriptionType.PROCESS_START_EVENT)
            .setInterrupting(true)
            .setLastEvaluated(false)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("cond-start")
            .setActivityDefinitionKey("startEvent1")
            .setConditionExpression("=amount > 100")
            .setTenantId("t1");

    // 分区 1 CREATED -> wire 序列化 -> 分区 2 DISTRIBUTE_CREATED
    final ConditionalSubscriptionRecord decoded = wireRoundTrip(rec);
    repo1
        .getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.CREATED.getValueType(),
            ConditionalSubscriptionLifeCycle.CREATED,
            rec);
    repo2
        .getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED.getValueType(),
            ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED,
            decoded);

    assertArrayEquals(
        toBytes(repo1.conditionalEventRepository().query(subId).get()),
        toBytes(repo2.conditionalEventRepository().query(subId).get()));

    // 分区 1 CANCELED -> wire 序列化 -> 分区 2 DISTRIBUTE_CANCELED
    repo1
        .getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.CANCELED.getValueType(),
            ConditionalSubscriptionLifeCycle.CANCELED,
            rec);
    repo2
        .getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED.getValueType(),
            ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED,
            wireRoundTrip(rec));

    assertTrue(repo1.conditionalEventRepository().query(subId).isEmpty());
    assertTrue(repo2.conditionalEventRepository().query(subId).isEmpty());
  }

  @Test
  void localSubscriptionWireReplayConvergesByteIdentically() {
    final long piId = Protocol.encodeShardId(2, 100L);
    final long actId = Protocol.encodeShardId(2, 101L);
    final long subId = Protocol.encodeShardId(2, 102L);
    final ConditionalSubscriptionRecord base =
        new ConditionalSubscriptionRecord()
            .setConditionalSubscriptionId(subId)
            .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
            .setInterrupting(false)
            .setLastEvaluated(false)
            .setProcessDefinitionId(10L)
            .setProcessDefinitionKey("cond-proc")
            .setProcessInstanceId(piId)
            .setActivityInstanceId(actId)
            .setActivityDefinitionKey("bCond")
            .setConditionExpression("=flag == true")
            .setTenantId("t1");

    // 同一 wire 日志序列在两个独立 RocksDB 实例上重放
    replaySequence(repo1, subId, base);
    replaySequence(repo2, subId, base);

    final ConditionalSubscriptionRecord r1 = repo1.conditionalEventRepository().query(subId).get();
    final ConditionalSubscriptionRecord r2 = repo2.conditionalEventRepository().query(subId).get();
    assertFalse(r1.isLastEvaluated());
    assertArrayEquals(toBytes(r1), toBytes(r2));
  }

  @Test
  void splitLocalFamilyDataExportsMainTableAndBothIndexesForTargetShardOnly() {
    final long subShard2 = Protocol.encodeShardId(2, 11L);
    final long subShard3 = Protocol.encodeShardId(3, 22L);
    repo1
        .conditionalEventRepository()
        .save(subShard2, localSub(subShard2, Protocol.encodeShardId(2, 100L), Protocol.encodeShardId(2, 200L)));
    repo1
        .conditionalEventRepository()
        .save(subShard3, localSub(subShard3, Protocol.encodeShardId(3, 100L), Protocol.encodeShardId(3, 200L)));

    final List<byte[]> exportedKeys = new ArrayList<>();
    repo1
        .conditionalEventRepository()
        .splitLocalFamilyData(
            2,
            (key, _) -> {
              exportedKeys.add(key);
              return true;
            });
    // 1 主表 + 1 流程实例索引 + 1 活动实例索引 = 3 条，且不包含 shard 3
    assertEquals(3, exportedKeys.size());
  }

  @Test
  void variableWriteEnqueuesZeroConditionalEvaluateCommandsWhenNoSubscriptionsExist() {
    final long piId = Protocol.encodeShardId(2, 500L);
    assertFalse(repo1.conditionalEventRepository().hasProcessInstanceSubscriptions(piId));

    final BusinessRepositoryFactory factory = mock(BusinessRepositoryFactory.class);
    when(factory.create()).thenReturn(repo1);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    final LogEventWriter writer =
        org.mockito.Mockito.spy(
            new LogEventWriter(
                factory,
                mock(TimerClock.class),
                repo1,
                null,
                shards,
                1,
                null,
                null,
                null,
                new SimpleMeterRegistry()));
    writer.enqueueConditionalEvaluateIfNeeded(piId, piId, List.of("a", "b"), false, null, 1L);
    verify(writer, never())
        .addCommand(anyLong(), any(ConditionalEvaluateLifeCycle.class), anyLong(), any());
  }

  private void replaySequence(
      final BusinessRepository repo, final long subId, final ConditionalSubscriptionRecord base) {
    final ConditionalSubscriptionRecord created = wireRoundTrip(base);
    repo.getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.CREATED.getValueType(),
            ConditionalSubscriptionLifeCycle.CREATED,
            created);

    final ConditionalSubscriptionRecord updTrue = wireRoundTrip(created);
    updTrue.setLastEvaluated(true);
    repo.getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.UPDATED.getValueType(),
            ConditionalSubscriptionLifeCycle.UPDATED,
            wireRoundTrip(updTrue));

    final ConditionalSubscriptionRecord updFalse = wireRoundTrip(updTrue);
    updFalse.setLastEvaluated(false);
    repo.getAppliers()
        .applyState(
            subId,
            ConditionalSubscriptionLifeCycle.UPDATED.getValueType(),
            ConditionalSubscriptionLifeCycle.UPDATED,
            wireRoundTrip(updFalse));
  }

  private static ConditionalSubscriptionRecord localSub(
      final long subId, final long piId, final long actId) {
    return new ConditionalSubscriptionRecord()
        .setConditionalSubscriptionId(subId)
        .setSubscriptionType(ConditionalSubscriptionType.BOUNDARY_EVENT)
        .setInterrupting(false)
        .setLastEvaluated(false)
        .setProcessDefinitionId(10L)
        .setProcessDefinitionKey("cond-proc")
        .setProcessInstanceId(piId)
        .setActivityInstanceId(actId)
        .setActivityDefinitionKey("bCond")
        .setConditionExpression("=x > 1")
        .setTenantId("t1");
  }

  private static ConditionalSubscriptionRecord wireRoundTrip(
      final ConditionalSubscriptionRecord src) {
    final UnsafeBuffer buf = new UnsafeBuffer(new byte[src.getLength()]);
    src.write(buf, 0);
    final ConditionalSubscriptionRecord out = new ConditionalSubscriptionRecord();
    out.wrap(buf, 0, src.getLength());
    return out;
  }

  private static byte[] toBytes(final ConditionalSubscriptionRecord rec) {
    final byte[] bytes = new byte[rec.getLength()];
    rec.write(new UnsafeBuffer(bytes), 0);
    return bytes;
  }

  private KvStore openDb(final String name, final int partitionId) {
    return new DefaultRocksdbFactory()
        .createDb(
            tempDir.resolve(name).toString(),
            new SimpleMeterRegistry(),
            partitionId,
            new RocksdbConfiguration(),
            BusinessRepositoryColumnFamilies.DEFAULT);
  }

  private static BusinessRepository createRepo(final KvStore db, final int partitionId) {
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(PartitionId.from("business-raft", partitionId));
    return new RocksdbBusinessRepositoryFactory(db, shards, null, new SimpleMeterRegistry())
        .create();
  }
}
