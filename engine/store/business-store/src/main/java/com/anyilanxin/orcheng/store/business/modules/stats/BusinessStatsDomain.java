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
package com.anyilanxin.orcheng.store.business.modules.stats;

/**
 * 本地业务统计计数域编码（持久化键域段 int，一经分配永不复用）。
 *
 * <p>{@code shardScoped == true} 的域存储在 {@code BUSINESS_SHARD_STATS(LOCAL_COLUMN_FAMILY)}，键前缀为实体归属的
 * {@code shardId}，通过 {@code DataSplit} 随分片拆分/合并/摘除原生迁移，查询按本分区分片 + 代理分片汇总； {@code shardScoped ==
 * false} 的域存储在 {@code BUSINESS_LOCAL_STATS(DEFAULT_COLUMN_FAMILY)}， 仅维护本分区本地部署副本计数，不使用 {@code
 * GLOBAL_COLUMN_FAMILY}，也不在分片合并时被迁出分区覆盖。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public enum BusinessStatsDomain {
  /** 流程定义（本分区本地副本计数，固定 shard = BUSINESS_RAFT_GLOBAL_SHARD） */
  PROCESS_DEFINITION(1, false),
  /** 已部署模版（本分区本地字节资源中 ResourceType.TEMPLATE，固定 shard = BUSINESS_RAFT_GLOBAL_SHARD） */
  TEMPLATE(2, false),
  /** 运行中流程实例（PROCESS_INSTANCE，按实体 shardId 分桶） */
  PROCESS_INSTANCE_ACTIVE(3, true),
  /** 已完结归档流程实例（HISTORY_ARCHIVE_PROCESS_INSTANCE，按实体 shardId 分桶） */
  PROCESS_INSTANCE_HISTORY(4, true),
  /** 活跃用户任务（USER_TASK，按实体 shardId 分桶） */
  USER_TASK_ACTIVE(5, true),
  /** 已完结归档用户任务（HISTORY_ARCHIVE_USER_TASK，按实体 shardId 分桶） */
  USER_TASK_HISTORY(6, true),
  /** 活跃作业（JOB，按实体 shardId 分桶） */
  JOB(7, true),
  /** 开始事件定时器（START_EVENT_TIMER，按实体 shardId 分桶） */
  TIMER_START(8, true),
  /** 活动/边界定时器（TIMER，按实体 shardId 分桶） */
  TIMER_ACTIVITY(9, true),
  /** 开始事件消息订阅（本分区本地副本计数，固定 shard = BUSINESS_RAFT_GLOBAL_SHARD） */
  MESSAGE_SUBSCRIPTION_START(10, false),
  /** 实例/活动消息订阅（MESSAGE_SUBSCRIPTION，按实体 shardId 分桶） */
  MESSAGE_SUBSCRIPTION_ACTIVITY(11, true),
  /** 开始事件信号订阅（本分区本地副本计数，固定 shard = BUSINESS_RAFT_GLOBAL_SHARD） */
  SIGNAL_SUBSCRIPTION_START(12, false),
  /** 实例/活动信号订阅（SIGNAL_SUBSCRIPTION，按实体 shardId 分桶） */
  SIGNAL_SUBSCRIPTION_ACTIVITY(13, true),
  ;

  private final int code;
  private final boolean shardScoped;

  BusinessStatsDomain(final int code, final boolean shardScoped) {
    this.code = code;
    this.shardScoped = shardScoped;
  }

  public int code() {
    return code;
  }

  public boolean isShardScoped() {
    return shardScoped;
  }
}
