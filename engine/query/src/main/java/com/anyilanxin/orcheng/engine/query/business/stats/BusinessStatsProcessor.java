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

import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.processinstance.ProcessInstanceState;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerState;
import com.anyilanxin.orcheng.protocol.business.record.command.usertask.UserTaskState;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.ImmutableBusinessStatsRepository;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 分区级 O(1) 本地业务统计查询处理器：
 *
 * <ul>
 *   <li>分片业务域：按当前分区的 {@link BusinessRepository#partitionShardIds()}（本分区分片 + 代理分片）汇总 {@code
 *       BUSINESS_SHARD_STATS} 计数；
 *   <li>部署本地域：直接读取本分区 {@code BUSINESS_LOCAL_STATS}（{@code BUSINESS_RAFT_GLOBAL_SHARD}）。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class BusinessStatsProcessor implements QueryProcessor<BusinessStatsQueryVo> {

  @Override
  public String type() {
    return QueryTypes.BUSINESS_STATS;
  }

  @Override
  public Class<BusinessStatsQueryVo> requestType() {
    return BusinessStatsQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final BusinessStatsQueryVo query) {
    final String domain = normalizeDomain(query.domain());
    final ImmutableBusinessStatsRepository stats = repository.businessStatsRepository();
    return switch (domain) {
      case "definition" -> {
        final long total =
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.PROCESS_DEFINITION, SUB_TOTAL);
        final long latestKeys =
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.PROCESS_DEFINITION, SUB_EXTRA_1);
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            List.of(BUSINESS_RAFT_GLOBAL_SHARD),
            total,
            orderedMap("total", total, "latestKeys", latestKeys),
            Map.of());
      }
      case "template" -> {
        final long total =
            stats.getCount(BUSINESS_RAFT_GLOBAL_SHARD, BusinessStatsDomain.TEMPLATE, SUB_TOTAL);
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            List.of(BUSINESS_RAFT_GLOBAL_SHARD),
            total,
            orderedMap("total", total),
            Map.of());
      }
      case "instance" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long running =
            stats.getSumCount(shards, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, SUB_TOTAL);
        final long completed =
            stats.getSumCount(shards, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put(
            "running",
            stats.getSumStateCounts(
                shards, BusinessStatsDomain.PROCESS_INSTANCE_ACTIVE, ProcessInstanceState.class));
        states.put(
            "completed",
            stats.getSumStateCounts(
                shards, BusinessStatsDomain.PROCESS_INSTANCE_HISTORY, ProcessInstanceState.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            running + completed,
            orderedMap("running", running, "completed", completed),
            states);
      }
      case "user-task" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long active =
            stats.getSumCount(shards, BusinessStatsDomain.USER_TASK_ACTIVE, SUB_TOTAL);
        final long completed =
            stats.getSumCount(shards, BusinessStatsDomain.USER_TASK_HISTORY, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put(
            "active",
            stats.getSumStateCounts(
                shards, BusinessStatsDomain.USER_TASK_ACTIVE, UserTaskState.class));
        states.put(
            "completed",
            stats.getSumStateCounts(
                shards, BusinessStatsDomain.USER_TASK_HISTORY, UserTaskState.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            active + completed,
            orderedMap("active", active, "completed", completed),
            states);
      }
      case "job" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long active = stats.getSumCount(shards, BusinessStatsDomain.JOB, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put("active", stats.getSumStateCounts(shards, BusinessStatsDomain.JOB, JobState.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            active,
            orderedMap("active", active),
            states);
      }
      case "timer" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long startEvent =
            stats.getSumCount(shards, BusinessStatsDomain.TIMER_START, SUB_TOTAL);
        final long activity =
            stats.getSumCount(shards, BusinessStatsDomain.TIMER_ACTIVITY, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put(
            "startEvent",
            stats.getSumStateCounts(shards, BusinessStatsDomain.TIMER_START, TimerState.class));
        states.put(
            "activity",
            stats.getSumStateCounts(shards, BusinessStatsDomain.TIMER_ACTIVITY, TimerState.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            startEvent + activity,
            orderedMap("startEvent", startEvent, "activity", activity),
            states);
      }
      case "message-subscription" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long startEvent =
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD,
                BusinessStatsDomain.MESSAGE_SUBSCRIPTION_START,
                SUB_TOTAL);
        final long activity =
            stats.getSumCount(shards, BusinessStatsDomain.MESSAGE_SUBSCRIPTION_ACTIVITY, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put(
            "activity",
            stats.getSumStateCounts(
                shards,
                BusinessStatsDomain.MESSAGE_SUBSCRIPTION_ACTIVITY,
                MessageSubscriptionType.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            startEvent + activity,
            orderedMap("startEvent", startEvent, "activity", activity),
            states);
      }
      case "signal-subscription" -> {
        final int[] shards = resolvePartitionShards(repository);
        final long startEvent =
            stats.getCount(
                BUSINESS_RAFT_GLOBAL_SHARD,
                BusinessStatsDomain.SIGNAL_SUBSCRIPTION_START,
                SUB_TOTAL);
        final long activity =
            stats.getSumCount(shards, BusinessStatsDomain.SIGNAL_SUBSCRIPTION_ACTIVITY, SUB_TOTAL);
        final Map<String, Map<String, Long>> states = new LinkedHashMap<>();
        states.put(
            "activity",
            stats.getSumStateCounts(
                shards,
                BusinessStatsDomain.SIGNAL_SUBSCRIPTION_ACTIVITY,
                SignalSubscriptionType.class));
        yield new BusinessStatsVo(
            domain,
            query.partitionId(),
            toList(shards),
            startEvent + activity,
            orderedMap("startEvent", startEvent, "activity", activity),
            states);
      }
      default -> throw new IllegalArgumentException("不支持的业务统计域: " + query.domain());
    };
  }

  private static int[] resolvePartitionShards(final BusinessRepository repository) {
    final int[] shards = repository.partitionShardIds();
    if (shards == null || shards.length == 0) {
      throw new IllegalStateException("分区分片列表为空，无法汇总分片统计");
    }
    return shards;
  }

  private static List<Integer> toList(final int[] shards) {
    final List<Integer> list = new ArrayList<>(shards.length);
    for (final int shard : shards) {
      list.add(shard);
    }
    return list;
  }

  private static String normalizeDomain(final String raw) {
    if (raw == null || raw.isBlank()) {
      throw new IllegalArgumentException("domain 不能为空");
    }
    return raw.trim().toLowerCase(Locale.ROOT);
  }

  private static Map<String, Long> orderedMap(final String k1, final long v1) {
    final Map<String, Long> map = new LinkedHashMap<>();
    map.put(k1, v1);
    return map;
  }

  private static Map<String, Long> orderedMap(
      final String k1, final long v1, final String k2, final long v2) {
    final Map<String, Long> map = new LinkedHashMap<>();
    map.put(k1, v1);
    map.put(k2, v2);
    return map;
  }
}
