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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.broker.business.raft.step.transition.logstorage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.BusinessTransitionContent;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.logstream.BusinessLogStreamPartitionTransitionStep;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.impl.RaftContext;
import com.anyilanxin.orcheng.cluster.raft.logentry.LogAppender;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartition;
import com.anyilanxin.orcheng.cluster.raft.partition.impl.RaftPartitionServer;
import com.anyilanxin.orcheng.cluster.raft.storage.log.RaftLog;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.eventlog.EventLog;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@DisplayName("P0-E2: LogStorage / LogStream 直转角色必须重建")
class LogStorageDirectTransitionTest {

  private ConcurrencyControl directControl() {
    final ConcurrencyControl cc = mock(ConcurrencyControl.class);
    Mockito.doAnswer(inv -> new CompletableActorFuture<>()).when(cc).createFuture();
    Mockito.doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(cc)
        .run(Mockito.any(Runnable.class));
    return cc;
  }

  @Test
  @DisplayName("FOLLOWER->LEADER 及 LEADER->FOLLOWER 直转时移除旧存储并按新角色重建")
  void logStorageRebuildsOnDirectRoleTransition() {
    final var step = new BusinessLogStoragePartitionTransitionStep();
    final var context = mock(BusinessTransitionContent.class);
    final var partition = mock(RaftPartition.class);
    final var server = mock(RaftPartitionServer.class);
    final var raftCtx = mock(RaftContext.class);
    final var raftLog = mock(RaftLog.class);
    final var appender = mock(LogAppender.class);
    final var oldStore = mock(BusinessRaftEventStore.class);
    final var cc = directControl();

    when(context.getConcurrencyControl()).thenReturn(cc);
    when(context.getRaftPartition()).thenReturn(partition);
    when(context.getRaftPartitionId()).thenReturn(PartitionId.from("business", 1));
    when(partition.getServer()).thenReturn(server);
    when(server.getContext()).thenReturn(raftCtx);
    when(raftCtx.getLog()).thenReturn(raftLog);
    when(server.getAppender()).thenReturn(Optional.of(appender));
    when(server.getTerm()).thenReturn(2L);
    when(context.getEventStore()).thenReturn(oldStore);

    step.onLeader(context, 2L).join(5, TimeUnit.SECONDS);

    verify(server).removeCommitListener(oldStore);
    verify(context).setEventStore(null);
    verify(context).setEventStore(Mockito.argThat(s -> s != null && s != oldStore));
  }

  @Test
  @DisplayName("BusinessLogStreamPartitionTransitionStep 直转角色时关闭旧 EventLog 并重建")
  void logStreamClosesOldEventLogOnDirectTransition() {
    final var step = new BusinessLogStreamPartitionTransitionStep();
    final var context = mock(BusinessTransitionContent.class);
    final var partition = mock(RaftPartition.class);
    final var oldLog = mock(EventLog.class);
    final var store = mock(BusinessRaftEventStore.class);
    final var cc = directControl();
    final var cfg = new BrokerCfg();

    when(context.getConcurrencyControl()).thenReturn(cc);
    when(context.getRaftPartition()).thenReturn(partition);
    when(partition.name()).thenReturn("business-1");
    when(context.getRaftPartitionId()).thenReturn(PartitionId.from("business", 1));
    when(context.getEventLog()).thenReturn(oldLog);
    when(context.getEventStore()).thenReturn(store);
    when(context.getMaxFragmentSize()).thenReturn(4 * 1024 * 1024);
    when(context.getBrokerCfg()).thenReturn(cfg);
    when(store.getLastCommittedPosition()).thenReturn(0L);

    step.onFollower(context, 3L).join(5, TimeUnit.SECONDS);

    verify(oldLog).close();
    verify(context).setEventLog(null);
    verify(context).setEventLog(Mockito.argThat(l -> l != null && l != oldLog));
    assertThat(oldLog).isNotNull();
  }
}
