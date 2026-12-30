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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeSerialBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.signal.processor.SignalSubscriptionCorrelateProcessor;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalDistributeCorrelateRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.signal.applier.impl.RocksdbRepositorySignalCorrelatedApplierImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 真实 RocksDB 回归测试：同分区多条 interrupting Signal 订阅在 CORRELATED 同步删除时不串读、不漏触发。 */
class SignalCorrelateRocksdbIterationTest {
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
  void multipleInterruptingSignalSubscriptionsAllCorrelateAndDeleteCleanly() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final RaftPartitionShards partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    final BusinessRepository realRepo =
        new RocksdbBusinessRepositoryFactory(db, partitionShards, null, new SimpleMeterRegistry())
            .create();
    final var signalRepo = realRepo.signalEventRepository();
    final var activityRepo = realRepo.instanceRepository();
    final var correlatedApplier = new RocksdbRepositorySignalCorrelatedApplierImpl(realRepo);

    final List<Long> subIds = new ArrayList<>();
    for (int i = 1; i <= 5; i++) {
      final long actId = Protocol.encodeShardId(2, 100L + i);
      final long piId = Protocol.encodeShardId(2, 200L + i);
      final long subId = Protocol.encodeShardId(2, 300L + i);
      subIds.add(subId);
      activityRepo.save(
          actId,
          new ActivityInstanceRecord()
              .setActivityInstanceId(actId)
              .setProcessInstanceId(piId)
              .setRootProcessInstanceId(piId)
              .setParentActivityInstanceId(piId)
              .setProcessDefinitionId(10L)
              .setProcessDefinitionKey("proc-sig")
              .setActivityDefinitionKey("catch-" + i)
              .setTenantId("t1")
              .setState(ActivityInstanceState.ACTIVE)
              .setLifeCycle(ActivityInstanceLifeCycle.ACTIVATED));
      signalRepo.save(
          subId,
          new SignalSubscriptionRecord()
              .setSignalSubscriptionId(subId)
              .setSignalName("fanout-sig")
              .setSignalType(SignalSubscriptionType.ACTIVITY)
              .setInterrupting(true)
              .setProcessDefinitionId(10L)
              .setProcessDefinitionKey("proc-sig")
              .setProcessInstanceId(piId)
              .setActivityInstanceId(actId)
              .setActivityDefinitionKey("catch-" + i)
              .setTenantId("t1"));
    }

    final LogEventWriter writer = mock(LogEventWriter.class);
    final Behavior behavior = mock(Behavior.class);
    when(writer.getRepository()).thenReturn(realRepo);
    when(writer.behavior()).thenReturn(behavior);
    final var timerChecker =
        mock(com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(behavior.variableBehavior()).thenReturn(mock(VariableBehavior.class));
    when(behavior.distributeSerialBehavior()).thenReturn(mock(DistributeSerialBehavior.class));

    final List<Long> correlatedIds = new ArrayList<>();
    doAnswer(
            inv -> {
              final long key = inv.getArgument(0);
              final ValueLifeCycle lc = inv.getArgument(1);
              final Object payload = inv.getArgument(3);
              if (lc == SignalSubscriptionLifeCycle.CORRELATED
                  && payload instanceof final SignalSubscriptionRecord sub) {
                correlatedIds.add(key);
                // 模拟引擎真实行为：addEvent 同步触发 applier 删除同一列族中的订阅行
                correlatedApplier.applyState(key, sub);
              }
              return null;
            })
        .when(writer)
        .addEvent(anyLong(), any(ValueLifeCycle.class), anyLong(), any());

    final SignalSubscriptionCorrelateProcessor processor =
        new SignalSubscriptionCorrelateProcessor(writer);
    final SignalDistributeCorrelateRecord cmd =
        new SignalDistributeCorrelateRecord()
            .setDistributeSignalSubscriptionId(Protocol.encodeShardId(2, 999L))
            .setSignalName("fanout-sig")
            .setTenantId("t1");
    @SuppressWarnings("unchecked")
    final BusinessLogRecord<SignalDistributeCorrelateRecord> logRecord =
        mock(BusinessLogRecord.class);
    when(logRecord.getKey()).thenReturn(cmd.getDistributeSignalSubscriptionId());
    when(logRecord.getRequestId()).thenReturn(1L);
    when(logRecord.getValue()).thenReturn(cmd);

    processor.processRecordNew(logRecord);

    assertEquals(Set.copyOf(subIds), Set.copyOf(correlatedIds));
    assertEquals(5, correlatedIds.size());
    for (final long subId : subIds) {
      assertTrue(signalRepo.query(subId).isEmpty(), "Subscription should be deleted: " + subId);
    }
  }
}
