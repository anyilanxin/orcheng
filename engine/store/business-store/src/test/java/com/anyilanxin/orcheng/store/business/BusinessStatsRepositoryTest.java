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
import static com.anyilanxin.orcheng.store.business.modules.stats.ImmutableBusinessStatsRepository.SUB_TOTAL;
import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.processinstance.ProcessInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.usertask.UserTaskRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.core.ColumnCopyType;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 按分片前缀存储的本地 O(1) 业务统计仓储端到端测试（真实 RocksDB）： 覆盖全量域增量维护、分片拆分（writeShardData）与合并（merge）原生迁移无重算、
 * donor 摘除（removeShardData）以及缩容全合并下本分区部署统计不被覆盖。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class BusinessStatsRepositoryTest {

  @TempDir Path tempDir;

  @Test
  void shouldTrackIncrementalCountsAndStateTransitionsByShardId() {
    final KvStore db = createDb("incremental");
    final BusinessRepository repo = repository(db);
    final var stats = repo.businessStatsRepository();
    final int shard3 = 3;

    // 1. 模版资源（只计 .template -> ResourceType.TEMPLATE，落本地部署副本统计）
    final long tplId = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 1L);
    final long bpmnResId = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 2L);
    repo.byteArrayResourceRepository()
        .save(
            tplId,
            new ResourceDefinitionRecord()
                .setDeploymentId(10L)
                .setResourceDefinitionId(tplId)
                .setResourceDefinitionName("http.template"));
    repo.byteArrayResourceRepository()
        .save(
            bpmnResId,
            new ResourceDefinitionRecord()
                .setDeploymentId(10L)
                .setResourceDefinitionId(bpmnResId)
                .setResourceDefinitionName("demo.bpmn"));
    assertThat(stats.getCount(BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.TEMPLATE, SUB_TOTAL))
        .isEqualTo(1L);

    // 2. 流程实例（新增 -> 状态流转 -> 归档删除活跃 -> 历史清理）
    final long pi1 = Protocol.encodeShardId(shard3, 101L);
    final long pi2 = Protocol.encodeShardId(shard3, 102L);
    repo.processInstanceRepository().save(pi1, processInstance(pi1, ProcessInstanceState.ACTIVATED));
    repo.processInstanceRepository().save(pi2, processInstance(pi2, ProcessInstanceState.ACTIVATED));
    repo.processInstanceRepository()
        .update(pi2, processInstance(pi2, ProcessInstanceState.SUSPENDED));
    assertThat(stats.getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .isEqualTo(2L);
    assertThat(
            stats.getStateCounts(
                shard3, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, ProcessInstanceState.class))
        .containsExactlyInAnyOrderEntriesOf(Map.of("ACTIVATED", 1L, "SUSPENDED", 1L));

    repo.processInstanceRepository().delete(pi1);
    repo.historyArchiveRepository()
        .saveProcessInstance(pi1, processInstance(pi1, ProcessInstanceState.COMPLETED));
    assertThat(stats.getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(stats.getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(
            stats.getStateCounts(
                shard3, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, ProcessInstanceState.class))
        .containsExactlyEntriesOf(Map.of("COMPLETED", 1L));

    // 3. 用户任务（活跃 + 归档 + 随实例历史清理联动扣除）
    final long task1 = Protocol.encodeShardId(shard3, 201L);
    final long task2 = Protocol.encodeShardId(shard3, 202L);
    repo.userTaskRepository()
        .save(
            task1,
            new UserTaskRecord()
                .setTaskId(task1)
                .setProcessInstanceId(pi2)
                .setState(UserTaskState.PENDING));
    repo.userTaskRepository()
        .update(
            task1,
            new UserTaskRecord()
                .setTaskId(task1)
                .setProcessInstanceId(pi2)
                .setState(UserTaskState.ACTIVE));
    repo.historyArchiveRepository()
        .saveUserTask(
            pi1,
            new UserTaskRecord()
                .setTaskId(task2)
                .setProcessInstanceId(pi1)
                .setState(UserTaskState.COMPLETED));
    assertThat(stats.getStateCounts(shard3, BusinessStatsDomain.USER_TASK_ACTIVE, UserTaskState.class))
        .containsExactlyEntriesOf(Map.of("ACTIVE", 1L));
    assertThat(
            stats.getStateCounts(shard3, BusinessStatsDomain.USER_TASK_HISTORY, UserTaskState.class))
        .containsExactlyEntriesOf(Map.of("COMPLETED", 1L));

    repo.historyArchiveRepository().deleteByInstance(pi1);
    assertThat(stats.getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL))
        .isZero();
    assertThat(stats.getCount(shard3, BusinessStatsDomain.USER_TASK_HISTORY, SUB_TOTAL)).isZero();

    // 4. 作业（PENDING -> ACTIVE -> 删除）
    final long job1 = Protocol.encodeShardId(shard3, 301L);
    repo.jobRepository()
        .save(
            job1,
            new JobRecord()
                .setJobId(job1)
                .setJobKind(JobKindType.ACTIVITY)
                .setProcessDefinitionKey("p1")
                .setProcessDefinitionId(1L)
                .setProcessInstanceId(pi2)
                .setActivityInstanceId(1L)
                .setJobType("http")
                .setState(JobState.PENDING));
    repo.jobRepository()
        .update(
            job1,
            new JobRecord()
                .setJobId(job1)
                .setJobKind(JobKindType.ACTIVITY)
                .setProcessDefinitionKey("p1")
                .setProcessDefinitionId(1L)
                .setProcessInstanceId(pi2)
                .setActivityInstanceId(1L)
                .setJobType("http")
                .setState(JobState.ACTIVE));
    assertThat(stats.getStateCounts(shard3, BusinessStatsDomain.JOB, JobState.class))
        .containsExactlyEntriesOf(Map.of("ACTIVE", 1L));
    repo.jobRepository().delete(job1);
    assertThat(stats.getCount(shard3, BusinessStatsDomain.JOB, SUB_TOTAL)).isZero();

    // 5. 定时器（开始事件 + 活动定时均按 shardId 分桶）
    final long startTimer = Protocol.encodeShardId(shard3, 401L);
    final long actTimer = Protocol.encodeShardId(shard3, 402L);
    repo.timerEventRepository()
        .save(
            startTimer,
            new TimerEventRecord()
                .setTimerId(startTimer)
                .setTimerElementType(TimerElementType.PROCESS_START_EVENT)
                .setProcessDefinitionKey("p1")
                .setDueDate(1000L)
                .setState(TimerState.CREATED));
    repo.timerEventRepository()
        .save(
            actTimer,
            new TimerEventRecord()
                .setTimerId(actTimer)
                .setTimerElementType(TimerElementType.ACTIVITY)
                .setProcessDefinitionKey("p1")
                .setActivityInstanceId(10L)
                .setDueDate(2000L)
                .setState(TimerState.CREATED));
    assertThat(stats.getStateCounts(shard3, BusinessStatsDomain.TIMER_START, TimerState.class))
        .containsExactlyEntriesOf(Map.of("CREATED", 1L));
    assertThat(stats.getStateCounts(shard3, BusinessStatsDomain.TIMER_ACTIVITY, TimerState.class))
        .containsExactlyEntriesOf(Map.of("CREATED", 1L));

    // 6. 消息订阅 & 信号订阅（开始事件落部署副本统计，实例订阅按 shardId 分桶）
    final long startMsg = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 501L);
    final long actMsg = Protocol.encodeShardId(shard3, 502L);
    repo.messageEventRepository()
        .save(
            startMsg,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(startMsg)
                .setMessageType(MessageSubscriptionType.PROCESS_START_EVENT)
                .setMessageName("m1")
                .setProcessDefinitionKey("p1"));
    repo.messageEventRepository()
        .save(
            actMsg,
            new MessageSubscriptionRecord()
                .setMessageSubscriptionId(actMsg)
                .setMessageType(MessageSubscriptionType.BOUNDARY_EVENT)
                .setMessageName("m2")
                .setCorrelationKey("c1")
                .setActivityInstanceId(10L));
    final long startSig = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, 601L);
    final long actSig = Protocol.encodeShardId(shard3, 602L);
    repo.signalEventRepository()
        .save(
            startSig,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(startSig)
                .setSignalType(SignalSubscriptionType.PROCESS_START_EVENT)
                .setSignalName("s1")
                .setProcessDefinitionKey("p1"));
    repo.signalEventRepository()
        .save(
            actSig,
            new SignalSubscriptionRecord()
                .setSignalSubscriptionId(actSig)
                .setSignalType(SignalSubscriptionType.ACTIVITY)
                .setSignalName("s2")
                .setActivityInstanceId(10L));

    assertThat(
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.MESSAGE_SUBSCRIPTION_START, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(
            stats.getStateCounts(
                shard3,
                BusinessStatsDomain.MESSAGE_SUBSCRIPTION_ACTIVITY,
                MessageSubscriptionType.class))
        .containsExactlyEntriesOf(Map.of("BOUNDARY_EVENT", 1L));
    assertThat(
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.SIGNAL_SUBSCRIPTION_START, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(
            stats.getStateCounts(
                shard3,
                BusinessStatsDomain.SIGNAL_SUBSCRIPTION_ACTIVITY,
                SignalSubscriptionType.class))
        .containsExactlyEntriesOf(Map.of("ACTIVITY", 1L));
  }

  @Test
  void shouldMigrateShardStatsViaDataSplitWithoutAnyRebuild() {
    final KvStore donorDb = createDb("surgery-donor");
    final BusinessRepository donor = repository(donorDb);
    final int shard3 = 3;
    final int shard4 = 4;
    final int shard5 = 5;

    // donor 持有分片 3（2 条运行实例 + 1 条归档实例 + 1 条开始定时）与分片 4（1 条运行实例）
    final long s3Pi1 = Protocol.encodeShardId(shard3, 11L);
    final long s3Pi2 = Protocol.encodeShardId(shard3, 12L);
    final long s3Hist = Protocol.encodeShardId(shard3, 13L);
    final long s3StartTimer = Protocol.encodeShardId(shard3, 14L);
    final long s4Pi1 = Protocol.encodeShardId(shard4, 21L);
    donor
        .processInstanceRepository()
        .save(s3Pi1, processInstance(s3Pi1, ProcessInstanceState.ACTIVATED));
    donor
        .processInstanceRepository()
        .save(s3Pi2, processInstance(s3Pi2, ProcessInstanceState.SUSPENDED));
    donor
        .historyArchiveRepository()
        .saveProcessInstance(s3Hist, processInstance(s3Hist, ProcessInstanceState.COMPLETED));
    donor
        .timerEventRepository()
        .save(
            s3StartTimer,
            new TimerEventRecord()
                .setTimerId(s3StartTimer)
                .setTimerElementType(TimerElementType.PROCESS_START_EVENT)
                .setProcessDefinitionKey("p1")
                .setDueDate(1000L)
                .setState(TimerState.CREATED));
    donor
        .processInstanceRepository()
        .save(s4Pi1, processInstance(s4Pi1, ProcessInstanceState.ACTIVATED));

    // receiver 原有分片 5（1 条运行实例）与 2 个本地模版（部署副本统计）
    final KvStore receiverDb = createDb("surgery-receiver");
    final BusinessRepository receiver = repository(receiverDb);
    final long s5Pi1 = Protocol.encodeShardId(shard5, 31L);
    receiver
        .processInstanceRepository()
        .save(s5Pi1, processInstance(s5Pi1, ProcessInstanceState.ACTIVATED));
    for (long i = 1; i <= 2; i++) {
      final long tplId = Protocol.encodeShardId(BUSINESS_RAFT_GLOBAL_SHARD, i);
      receiver
          .byteArrayResourceRepository()
          .save(
              tplId,
              new ResourceDefinitionRecord()
                  .setDeploymentId(10L)
                  .setResourceDefinitionId(tplId)
                  .setResourceDefinitionName("t" + i + ".template"));
    }

    // 1. 扩容/迁移拆分：仅写出分片 3 并合并进 receiver（零重算！BUSINESS_SHARD_STATS 随 DataSplit 迁移）
    final Path payload = tempDir.resolve("stats-payload");
    donor.writeShardData(shard3, payload);
    receiverDb.merge(
        payload,
        BusinessRepositoryColumnFamilies.migrationFamilies(),
        ColumnCopyType.VIRTUAL_FAMILY);

    // receiver 聚合 {自有分片 5, 代理分片 3} 直接得到精确合并值，且本地模版计数（2）不受影响
    final int[] receiverShards = new int[] {shard5, shard3};
    assertThat(
            receiver
                .businessStatsRepository()
                .getSumCount(receiverShards, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .isEqualTo(3L);
    assertThat(
            receiver
                .businessStatsRepository()
                .getSumStateCounts(
                    receiverShards,
                    BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE,
                    ProcessInstanceState.class))
        .containsExactlyInAnyOrderEntriesOf(Map.of("ACTIVATED", 2L, "SUSPENDED", 1L));
    assertThat(
            receiver
                .businessStatsRepository()
                .getSumCount(
                    receiverShards, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(
            receiver
                .businessStatsRepository()
                .getSumCount(receiverShards, BusinessStatsDomain.TIMER_START, SUB_TOTAL))
        .isEqualTo(1L);
    assertThat(
            receiver
                .businessStatsRepository()
                .getCount(BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.TEMPLATE, SUB_TOTAL))
        .isEqualTo(2L);

    // 2. donor 摘除分片 3：DataSplit 自动删除分片 3 统计行，分片 4 统计完好无损（零重算）
    donor.removeShardData(shard3);
    assertThat(
            donor
                .businessStatsRepository()
                .getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .isZero();
    assertThat(
            donor
                .businessStatsRepository()
                .getCount(shard3, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL))
        .isZero();
    assertThat(
            donor.businessStatsRepository().getCount(shard3, BusinessStatsDomain.TIMER_START, SUB_TOTAL))
        .isZero();
    assertThat(
            donor
                .businessStatsRepository()
                .getCount(shard4, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL))
        .isEqualTo(1L);
  }

  private ProcessInstanceRecord processInstance(
      final long id, final ProcessInstanceState state) {
    return new ProcessInstanceRecord()
        .setProcessInstanceId(id)
        .setRootProcessInstanceId(id)
        .setProcessDefinitionId(1L)
        .setProcessDefinitionKey("p1")
        .setState(state);
  }

  private KvStore createDb(final String name) {
    return new DefaultRocksdbFactory()
        .createDb(
            tempDir.resolve(name).toString(),
            new SimpleMeterRegistry(),
            0,
            new RocksdbConfiguration(),
            BusinessRepositoryColumnFamilies.DEFAULT);
  }

  private BusinessRepository repository(final KvStore db) {
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }
}
