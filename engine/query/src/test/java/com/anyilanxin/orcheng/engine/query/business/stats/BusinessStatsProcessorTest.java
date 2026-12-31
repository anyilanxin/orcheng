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
package com.anyilanxin.orcheng.engine.query.business.stats;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;
import static com.anyilanxin.orcheng.store.business.modules.stats.ImmutableBusinessStatsRepository.SUB_EXTRA_1;
import static com.anyilanxin.orcheng.store.business.modules.stats.ImmutableBusinessStatsRepository.SUB_TOTAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link BusinessStatsProcessor} 单元测试：验证全部 8 个业务域按本分区分片 + 代理分片汇总以及非法域参数拒绝。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class BusinessStatsProcessorTest {

  private BusinessStatsProcessor processor;
  private BusinessRepository repository;
  private MutableBusinessStatsRepository stats;
  private final int[] expectedShards = new int[] {3, 5};

  @BeforeEach
  void setUp() {
    processor = new BusinessStatsProcessor();
    repository = mock(BusinessRepository.class);
    stats = mock(MutableBusinessStatsRepository.class);
    when(repository.partitionShardIds()).thenReturn(expectedShards);
    when(repository.businessStatsRepository()).thenReturn(stats);
  }

  @Test
  void shouldReturnDefinitionAndTemplateStatsFromLocalDeploymentShard() {
    when(stats.getCount(
            BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.PROCESS_DEFINITION, SUB_TOTAL))
        .thenReturn(12L);
    when(stats.getCount(
            BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.PROCESS_DEFINITION, SUB_EXTRA_1))
        .thenReturn(4L);
    when(stats.getCount(BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.TEMPLATE, SUB_TOTAL))
        .thenReturn(7L);

    final BusinessStatsVo defVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(1, "definition"));
    assertThat(defVo.shardIds()).containsExactly(BUSINESS_RAFT_GLOBAL_SHARD);
    assertThat(defVo.total()).isEqualTo(12L);
    assertThat(defVo.groups()).containsEntry("total", 12L).containsEntry("latestKeys", 4L);

    final BusinessStatsVo tplVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(1, "template"));
    assertThat(tplVo.shardIds()).containsExactly(BUSINESS_RAFT_GLOBAL_SHARD);
    assertThat(tplVo.total()).isEqualTo(7L);
    assertThat(tplVo.groups()).containsEntry("total", 7L);
  }

  @Test
  void shouldAggregateOwnAndProxiedShardsAcrossInstanceTaskJobTimerAndSubscriptions() {
    when(stats.getSumCount(
            expectedShards, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .thenReturn(10L);
    when(stats.getSumCount(
            expectedShards, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL))
        .thenReturn(25L);
    when(stats.getSumStateCounts(
            expectedShards,
            BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE,
            ProcessInstanceState.class))
        .thenReturn(Map.of("ACTIVATED", 8L, "SUSPENDED", 2L));
    when(stats.getSumStateCounts(
            expectedShards,
            BusinessStatsDomain.PROCESS_INSTANCE_HISTORY,
            ProcessInstanceState.class))
        .thenReturn(Map.of("COMPLETED", 20L, "TERMINATED", 5L));

    final BusinessStatsVo piVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(2, "instance"));
    assertThat(piVo.shardIds()).containsExactly(3, 5);
    assertThat(piVo.total()).isEqualTo(35L);
    assertThat(piVo.groups()).containsEntry("running", 10L).containsEntry("completed", 25L);
    assertThat(piVo.states().get("running")).containsEntry("ACTIVATED", 8L);

    when(stats.getSumCount(expectedShards, BusinessStatsDomain.USER_TASK_ACTIVE, SUB_TOTAL))
        .thenReturn(6L);
    when(stats.getSumCount(expectedShards, BusinessStatsDomain.USER_TASK_HISTORY, SUB_TOTAL))
        .thenReturn(14L);
    when(stats.getSumStateCounts(
            expectedShards, BusinessStatsDomain.USER_TASK_ACTIVE, UserTaskState.class))
        .thenReturn(Map.of("ACTIVE", 6L));
    when(stats.getSumStateCounts(
            expectedShards, BusinessStatsDomain.USER_TASK_HISTORY, UserTaskState.class))
        .thenReturn(Map.of("COMPLETED", 14L));
    final BusinessStatsVo taskVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(2, "user-task"));
    assertThat(taskVo.shardIds()).containsExactly(3, 5);
    assertThat(taskVo.total()).isEqualTo(20L);

    when(stats.getSumCount(expectedShards, BusinessStatsDomain.JOB, SUB_TOTAL)).thenReturn(9L);
    when(stats.getSumStateCounts(expectedShards, BusinessStatsDomain.JOB, JobState.class))
        .thenReturn(Map.of("PENDING", 5L, "ACTIVE", 4L));
    final BusinessStatsVo jobVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(2, "job"));
    assertThat(jobVo.total()).isEqualTo(9L);
    assertThat(jobVo.states().get("active")).containsEntry("PENDING", 5L);

    when(stats.getSumCount(expectedShards, BusinessStatsDomain.TIMER_START, SUB_TOTAL))
        .thenReturn(3L);
    when(stats.getSumCount(expectedShards, BusinessStatsDomain.TIMER_ACTIVITY, SUB_TOTAL))
        .thenReturn(11L);
    when(stats.getSumStateCounts(
            expectedShards, BusinessStatsDomain.TIMER_START, TimerState.class))
        .thenReturn(Map.of("CREATED", 3L));
    when(stats.getSumStateCounts(
            expectedShards, BusinessStatsDomain.TIMER_ACTIVITY, TimerState.class))
        .thenReturn(Map.of("CREATED", 11L));
    final BusinessStatsVo timerVo =
        (BusinessStatsVo) processor.process(repository, new BusinessStatsQueryVo(2, "timer"));
    assertThat(timerVo.total()).isEqualTo(14L);
    assertThat(timerVo.groups()).containsEntry("startEvent", 3L).containsEntry("activity", 11L);

    when(stats.getCount(
            BUSINESS_RAFT_GLOBAL_SHARD,
            BusinessStatsDomain.MESSAGE_SUBSCRIPTION_START,
            SUB_TOTAL))
        .thenReturn(2L);
    when(stats.getSumCount(
            expectedShards, BusinessStatsDomain.MESSAGE_SUBSCRIPTION_ACTIVITY, SUB_TOTAL))
        .thenReturn(4L);
    when(stats.getSumStateCounts(
            expectedShards,
            BusinessStatsDomain.MESSAGE_SUBSCRIPTION_ACTIVITY,
            MessageSubscriptionType.class))
        .thenReturn(Map.of("BOUNDARY_EVENT", 4L));
    final BusinessStatsVo msgVo =
        (BusinessStatsVo)
            processor.process(repository, new BusinessStatsQueryVo(2, "message-subscription"));
    assertThat(msgVo.total()).isEqualTo(6L);
    assertThat(msgVo.states().get("activity")).containsEntry("BOUNDARY_EVENT", 4L);

    when(stats.getCount(
            BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.SIGNAL_SUBSCRIPTION_START, SUB_TOTAL))
        .thenReturn(1L);
    when(stats.getSumCount(
            expectedShards, BusinessStatsDomain.SIGNAL_SUBSCRIPTION_ACTIVITY, SUB_TOTAL))
        .thenReturn(5L);
    when(stats.getSumStateCounts(
            expectedShards,
            BusinessStatsDomain.SIGNAL_SUBSCRIPTION_ACTIVITY,
            SignalSubscriptionType.class))
        .thenReturn(Map.of("ACTIVITY", 5L));
    final BusinessStatsVo sigVo =
        (BusinessStatsVo)
            processor.process(repository, new BusinessStatsQueryVo(2, "signal-subscription"));
    assertThat(sigVo.total()).isEqualTo(6L);
    assertThat(sigVo.states().get("activity")).containsEntry("ACTIVITY", 5L);
  }

  @Test
  void shouldRejectUnknownOrBlankDomain() {
    assertThatThrownBy(
            () -> processor.process(repository, new BusinessStatsQueryVo(1, "unknown")))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> processor.process(repository, new BusinessStatsQueryVo(1, " ")))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
