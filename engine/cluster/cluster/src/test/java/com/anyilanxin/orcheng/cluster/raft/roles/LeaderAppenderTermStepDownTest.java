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
package com.anyilanxin.orcheng.cluster.raft.roles;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.raft.RaftServer;
import com.anyilanxin.orcheng.cluster.raft.cluster.RaftMember.Type;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.DefaultRaftMember;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.RaftClusterContext;
import com.anyilanxin.orcheng.cluster.raft.cluster.impl.RaftMemberContext;
import com.anyilanxin.orcheng.cluster.raft.impl.RaftContext;
import com.anyilanxin.orcheng.cluster.raft.protocol.AppendResponse;
import com.anyilanxin.orcheng.cluster.raft.protocol.RaftResponse.Status;
import com.anyilanxin.orcheng.cluster.raft.protocol.RaftServerProtocol;
import com.anyilanxin.orcheng.cluster.raft.protocol.VersionedAppendRequest;
import com.anyilanxin.orcheng.cluster.raft.storage.log.RaftLog;
import com.anyilanxin.orcheng.cluster.raft.storage.system.Configuration;
import com.anyilanxin.orcheng.cluster.utils.concurrent.ThreadContext;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * R2-P0-02：校验 {@link LeaderAppender} 收到高任期且 {@code succeeded=true} 的 AppendResponse 时，
 * 遵守 Raft §5.1 立即更新任期并退位为 FOLLOWER，不得继续推进 matchIndex / commitIndex。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class LeaderAppenderTermStepDownTest {

  private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

  @AfterEach
  void tearDown() {
    meterRegistry.close();
  }

  @Test
  void shouldStepDownOnHigherTermEvenWhenAppendResponseSucceeded() {
    final RaftContext raft = mock(RaftContext.class);
    final RaftLog log = mock(RaftLog.class);
    final RaftClusterContext cluster = mock(RaftClusterContext.class);
    final RaftServerProtocol protocol = mock(RaftServerProtocol.class);
    final ThreadContext threadContext = mock(ThreadContext.class);
    final RaftMemberContext member = mock(RaftMemberContext.class);

    final MemberId leaderId = MemberId.from("leader-1");
    final MemberId followerId = MemberId.from("follower-2");
    final DefaultRaftMember leaderMember = new DefaultRaftMember(leaderId, Type.ACTIVE, Instant.now());
    final DefaultRaftMember followerMember =
        new DefaultRaftMember(followerId, Type.ACTIVE, Instant.now());
    final Configuration config =
        new Configuration(1L, 1L, 1L, List.of(leaderMember, followerMember));

    when(raft.getName()).thenReturn("partition-1");
    when(raft.getMeterRegistry()).thenReturn(meterRegistry);
    when(raft.getMaxAppendBatchSize()).thenReturn(1024);
    when(raft.getElectionTimeout()).thenReturn(Duration.ofSeconds(1));
    when(raft.getMinStepDownFailureCount()).thenReturn(3);
    when(raft.getMaxQuorumResponseTimeout()).thenReturn(Duration.ofSeconds(2));
    when(raft.getLog()).thenReturn(log);
    when(log.isEmpty()).thenReturn(true);
    when(log.getFirstIndex()).thenReturn(1L);
    when(log.getLastIndex()).thenReturn(0L);
    when(raft.getTerm()).thenReturn(2L);
    when(raft.getLeader()).thenReturn(leaderMember);
    when(raft.getCluster()).thenReturn(cluster);
    when(cluster.getConfiguration()).thenReturn(config);
    when(cluster.getReplicationTargets()).thenReturn(Set.of(member));
    when(cluster.getQuorumForLong(any())).thenReturn(OptionalLong.of(Long.MAX_VALUE));
    when(raft.getProtocol()).thenReturn(protocol);
    when(raft.getThreadContext()).thenReturn(threadContext);

    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(threadContext)
        .execute(any(Runnable.class));

    when(member.isOpen()).thenReturn(true);
    when(member.hasReplicationContext()).thenReturn(true);
    when(member.getConfigTerm()).thenReturn(2L);
    when(member.getConfigIndex()).thenReturn(1L);
    when(member.canAppend()).thenReturn(true);
    when(member.canHeartbeat()).thenReturn(true);
    when(member.getMember()).thenReturn(followerMember);

    final AppendResponse higherTermSucceeded =
        AppendResponse.builder()
            .withStatus(Status.OK)
            .withTerm(5L)
            .withSucceeded(true)
            .withLastLogIndex(10L)
            .withConfigurationIndex(1L)
            .build();
    when(protocol.append(eq(followerId), any(VersionedAppendRequest.class)))
        .thenReturn(CompletableFuture.completedFuture(higherTermSucceeded));

    final LeaderRole leaderRole = new LeaderRole(raft);
    final LeaderAppender appender = new LeaderAppender(leaderRole);

    appender.appendEntries();

    // 必须按 Raft §5.1 立刻更新任期并退位，不得按 succeeded=true 推进复制状态或提交水位
    verify(raft).setTerm(5L);
    verify(raft).setLeader(null);
    verify(raft).transition(RaftServer.Role.FOLLOWER);
    verify(member, never()).appendSucceeded();
    verify(member, never()).setMatchIndex(anyLong());
    verify(raft, never()).setCommitIndex(anyLong());
  }
}
