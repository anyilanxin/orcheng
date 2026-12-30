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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.applier.impl.RocksdbRepositoryMessageSubscriptionDistributeCancelledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.message.record.MessageSubscriptionEntity;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 0 消息/信号存储层回归测试。 */
class MessageAndSignalRepositoryPhase0Test {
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
  void cancelledAppliersDeleteOnlyTargetedSubscriptionKey() {
    final RocksdbBusinessRepository repository = repository();
    final var repo = repository.messageEventRepository();
    final long subId1 = Protocol.encodeShardId(2, 1L);
    final long subId2 = Protocol.encodeShardId(2, 2L);

    final MessageSubscriptionRecord r1 =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId1)
            .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
            .setTenantId("t1")
            .setMessageName("m1")
            .setCorrelationKey("k1")
            .setActivityInstanceId(100L);
    final MessageSubscriptionRecord r2 =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId2)
            .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
            .setTenantId("t1")
            .setMessageName("m2")
            .setCorrelationKey("k1")
            .setActivityInstanceId(100L);
    repo.save(subId1, r1);
    repo.save(subId2, r2);

    new RocksdbRepositoryMessageSubscriptionCancelledApplierImpl(repository).applyState(subId1, r1);
    assertTrue(repo.query(subId1).isEmpty());
    assertTrue(repo.query(subId2).isPresent());
    assertNotNull(repo.correlationMessage("m2", "k1", "t1"));

    final long start1 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 10L);
    final long start2 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 11L);
    final MessageSubscriptionRecord s1 =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(start1)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("t1")
            .setMessageName("sm1")
            .setProcessDefinitionKey("proc-x");
    final MessageSubscriptionRecord s2 =
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(start2)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("t1")
            .setMessageName("sm2")
            .setProcessDefinitionKey("proc-x");
    repo.save(start1, s1);
    repo.save(start2, s2);

    new RocksdbRepositoryMessageSubscriptionDistributeCancelledApplierImpl(repository)
        .applyState(start1, s1);
    assertTrue(repo.query(start1).isEmpty());
    assertTrue(repo.query(start2).isPresent());
    assertNotNull(repo.correlationStartMessage("sm2", "t1"));
  }

  @Test
  void updateDeletesOldMessageCorrelationIndex() {
    final var repo = repository().messageEventRepository();
    final long subId = Protocol.encodeShardId(2, 20L);
    repo.save(
        subId,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("t1")
            .setMessageName("old-msg")
            .setCorrelationKey("old-key")
            .setActivityInstanceId(200L));

    repo.update(
        subId,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(subId)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("t1")
            .setMessageName("new-msg")
            .setCorrelationKey("new-key")
            .setActivityInstanceId(200L));

    assertNull(repo.correlationMessage("old-msg", "old-key", "t1"));
    assertNotNull(repo.correlationMessage("new-msg", "new-key", "t1"));
  }

  @Test
  void visitorStartMessageReturnsAllMatchingDefinitionsAndFiltersTenant() {
    final var repo = repository().messageEventRepository();
    final long s1 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 1L);
    final long s2 = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 2L);
    final long sOtherTenant = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 3L);

    repo.save(
        s1,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(s1)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("t1")
            .setMessageName("order-created")
            .setProcessDefinitionKey("proc-a"));
    repo.save(
        s2,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(s2)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("t1")
            .setMessageName("order-created")
            .setProcessDefinitionKey("proc-b"));
    repo.save(
        sOtherTenant,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(sOtherTenant)
            .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
            .setTenantId("t2")
            .setMessageName("order-created")
            .setProcessDefinitionKey("proc-c"));

    final List<String> matchedDefs = new ArrayList<>();
    repo.visitorStartMessage(
        "order-created",
        "t1",
        rec -> {
          matchedDefs.add(rec.getProcessDefinitionKey());
          return true;
        });
    assertEquals(Set.of("proc-a", "proc-b"), Set.copyOf(matchedDefs));
  }

  @Test
  void correlationMessageFiltersByProcessInstanceIdWithoutStoppingAtFirstMismatch() {
    final var repo = repository().messageEventRepository();
    final long sub1 = Protocol.encodeShardId(2, 1L);
    final long sub2 = Protocol.encodeShardId(2, 2L);

    repo.save(
        sub1,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(sub1)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("t1")
            .setMessageName("paid")
            .setCorrelationKey("order-1")
            .setProcessInstanceId(1001L)
            .setActivityInstanceId(2001L));
    repo.save(
        sub2,
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(sub2)
            .setMessageType(MessageSubscriptionType.ACTIVITY)
            .setTenantId("t1")
            .setMessageName("paid")
            .setCorrelationKey("order-1")
            .setProcessInstanceId(1002L)
            .setActivityInstanceId(2002L));

    final MessageSubscriptionRecord matched =
        repo.correlationMessage("paid", "order-1", "t1", 1002L);
    assertNotNull(matched);
    assertEquals(sub2, matched.getMessageSubscriptionId());
    assertNull(repo.correlationMessage("paid", "order-1", "t1", 9999L));
  }

  @Test
  void messageSubscriptionEntityWrapResetsStaleFields() {
    final MessageSubscriptionEntity entity = new MessageSubscriptionEntity();
    entity.wrap(
        new MessageSubscriptionRecord()
            .setMessageSubscriptionId(10L)
            .setMessageName("first")
            .setActivityDefinitionKey("act-1")
            .setInterrupting(true));
    entity.wrap(new MessageSubscriptionRecord().setMessageSubscriptionId(20L));

    assertEquals(20L, entity.getMessageSubscriptionId());
    assertEquals("", entity.getMessageName());
    assertEquals("", entity.getActivityDefinitionKey());
    assertEquals(false, entity.isInterrupting());
  }

  @Test
  void signalUpdateCorrelatePersistsAllDetailsAndVisitorsResetEntity() {
    final var repo = repository().signalEventRepository();
    final long correlateId = Protocol.encodeShardId(2, 50L);
    final SignalDistributeCorrelateRecord correlate =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(correlateId)
            .setSignalName("sig-all")
            .setTenantId("t1");
    correlate
        .subscriptionRecord()
        .add()
        .setSignalSubscriptionId(1L)
        .setSignalName("sig-all")
        .setSignalType(SignalSubscriptionType.ACTIVITY)
        .setTenantId("t1");
    correlate
        .subscriptionRecord()
        .add()
        .setSignalSubscriptionId(2L)
        .setSignalName("sig-all")
        .setSignalType(SignalSubscriptionType.BOUNDARY_EVENT)
        .setTenantId("t1");

    repo.updateCorrelate(correlateId, correlate);
    final List<SignalSubscriptionRecord> details = repo.queryCorrelateDetail(correlateId);
    assertEquals(
        Set.of(1L, 2L),
        details.stream()
            .map(SignalSubscriptionRecord::getSignalSubscriptionId)
            .collect(Collectors.toSet()));

    final long sig1 = Protocol.encodeShardId(2, 61L);
    final long sig2 = Protocol.encodeShardId(2, 62L);
    repo.save(
        sig1,
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(sig1)
            .setSignalName("sig-reset")
            .setSignalType(SignalSubscriptionType.ACTIVITY)
            .setActivityDefinitionKey("long-activity-key")
            .setTenantId("t1"));
    repo.save(
        sig2,
        new SignalSubscriptionRecord()
            .setSignalSubscriptionId(sig2)
            .setSignalName("sig-reset")
            .setSignalType(SignalSubscriptionType.ACTIVITY)
            .setTenantId("t1"));
    final List<String> actKeys = new ArrayList<>();
    repo.visitorSignal(
        "sig-reset",
        "t1",
        rec -> {
          actKeys.add(rec.getActivityDefinitionKey());
          return true;
        });
    assertEquals(Set.of("long-activity-key", ""), Set.copyOf(actKeys));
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
