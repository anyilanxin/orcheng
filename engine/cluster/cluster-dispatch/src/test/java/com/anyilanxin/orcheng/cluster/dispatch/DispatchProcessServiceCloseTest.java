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
package com.anyilanxin.orcheng.cluster.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.broker.client.admin.commandapi.AdminCommandApiHandle;
import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterCommunicationService;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingService;
import com.anyilanxin.orcheng.cluster.config.ClusterMetaStore;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.eventlog.BatchEntryReader;
import com.anyilanxin.orcheng.eventlog.EventLog;
import com.anyilanxin.orcheng.eventlog.EventLogReader;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.InstantSource;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * 回归验证 {@link DispatchProcessService#closeAsync()} 在带车道池的真实 Actor 调度环境下干净关闭：
 * 不会把自身 {@code closeFuture} 订阅注册回本 actor 而在关闭清理阶段抛出 {@code IllegalStateException: Actor
 * 'DispatchProcessService' 已关闭}。
 */
@DisplayName("DispatchProcessService 异步关闭不自订阅 closeFuture")
class DispatchProcessServiceCloseTest {

  @TempDir Path tempDir;

  private ActorScheduler scheduler;
  private SqliteAdminStore store;

  @AfterEach
  void tearDown() {
    if (scheduler != null) {
      scheduler.close();
    }
    if (store != null) {
      store.close();
    }
  }

  @Test
  @Timeout(30)
  @DisplayName("由外部 PartitionTransition actor 触发 closeAsync 时正常完成且 actor 进入终态")
  void closeAsyncFromTransitionActorCompletesCleanly() throws Exception {
    scheduler =
        ActorScheduler.newActorScheduler()
            .setCpuBoundActorThreadCount(2)
            .setIoBoundActorThreadCount(1)
            .build();
    scheduler.start();

    final EventLog logStream = mock(EventLog.class);
    final EventLogReader reader = mock(EventLogReader.class);
    final BatchEntryReader batchReader = mock(BatchEntryReader.class);
    final EventLogWriter serviceWriter = mock(EventLogWriter.class);
    final EventLogWriter dispatchWriter = mock(EventLogWriter.class);
    when(logStream.newReader()).thenReturn(reader);
    when(logStream.newBatchReader()).thenReturn(batchReader);
    when(logStream.newWriter()).thenReturn(serviceWriter, dispatchWriter);
    when(logStream.getLastCommittedPosition()).thenReturn(0L);

    store = SqliteAdminStore.open(tempDir);

    final PartitionId pid = PartitionId.from("admin-partition", 1);
    final RaftPartitionShards shards = mock(RaftPartitionShards.class);
    when(shards.getPartitionId()).thenReturn(pid);

    final DispatchProcessService service =
        new DispatchProcessService(
            mock(ClusterMetaStore.class),
            logStream,
            store,
            mock(AdminCommandApiHandle.class),
            shards,
            pid,
            new SimpleMeterRegistry(),
            TimerClock.passthrough(InstantSource.system()),
            scheduler,
            mock(MessagingService.class),
            mock(ClusterMembershipService.class),
            mock(ClusterDispatchClient.class),
            new BrokerCfg(),
            mock(ClusterTopologyService.class),
            mock(ClusterCommunicationService.class));

    scheduler.submitActor(service).get(10, TimeUnit.SECONDS);
    verify(logStream, timeout(10_000)).registerRecordAvailableListener(service);

    // 模拟 DispatchProcessServiceTransitionStep.close()：在另一个 actor 的线程中调用 closeAsync
    final TransitionCallerActor transitionActor = new TransitionCallerActor();
    scheduler.submitActor(transitionActor).get(10, TimeUnit.SECONDS);

    transitionActor.closeService(service).get(10, TimeUnit.SECONDS);

    assertThat(service.isActorClosed()).isTrue();
    verify(reader).close();
    verify(serviceWriter).close();
    verify(dispatchWriter).close();
    transitionActor.closeAsync().get(10, TimeUnit.SECONDS);
  }

  private static final class TransitionCallerActor extends Actor {
    ActorFuture<Void> closeService(final DispatchProcessService service) {
      final ActorFuture<Void> result = actor.createFuture();
      actor.run(() ->
          actor.runOnCompletion(
              service.closeAsync(),
              (ignored, error) -> {
                if (error != null) {
                  result.completeExceptionally(error);
                } else {
                  result.complete(null);
                }
              }));
      return result;
    }
  }
}
