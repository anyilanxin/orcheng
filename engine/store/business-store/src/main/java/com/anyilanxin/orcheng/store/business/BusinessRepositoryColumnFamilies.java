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

import static com.anyilanxin.orcheng.store.business.core.PredefinedColumnFamily.*;

import com.anyilanxin.orcheng.store.business.core.ColumnFamilies;
import com.anyilanxin.orcheng.store.business.core.PredefinedColumnFamily;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 数据列族
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum BusinessRepositoryColumnFamilies implements ColumnFamilies {
  // 本地数据,集群变更不进行数据迁移(仅在本分区存在)
  DEFAULT(DEFAULT_COLUMN_FAMILY, 0),
  DISTRIBUTE_PARALLEL(DEFAULT_COLUMN_FAMILY, 1),
  DISTRIBUTE_PARALLEL_INDEX(DEFAULT_COLUMN_FAMILY, 2),
  BUSINESS_VALUE_ROUTE(DEFAULT_COLUMN_FAMILY, 3),
  /** 预留编号槽位（历史路由缓存），禁止回收或复用编号 4。 */
  BUSINESS_VALUE_ROUTE_MESSAGE_CORRELATION(DEFAULT_COLUMN_FAMILY, 4),
  BUSINESS_VALUE_ROUTE_SIGN_CORRELATION(DEFAULT_COLUMN_FAMILY, 5),
  BUSINESS_VALUE_ROUTE_LOCK(DEFAULT_COLUMN_FAMILY, 6),
  SINK(DEFAULT_COLUMN_FAMILY, 7),
  PARTITION_STATE(DEFAULT_COLUMN_FAMILY, 8),
  /** 全局分发序号计数器（仅 1 分区写，key=0L -> latestDistSeq） */
  DISTRIBUTE_SEQUENCE(DEFAULT_COLUMN_FAMILY, 9),
  /** 全局分发完整流水（仅 1 分区写，key=distSeq -> DistributeParallelRecordEntity，可按安全水位 GC） */
  DISTRIBUTE_LOG(DEFAULT_COLUMN_FAMILY, 10),
  /** 受管目标分区集合（仅 1 分区写，key=partitionId -> ManagedPartitionDistEntity） */
  DISTRIBUTE_MANAGED_PARTITION(DEFAULT_COLUMN_FAMILY, 11),
  /** 按目标分区的有序分发队列（仅 1 分区写，key=(partitionId, distSeq) -> PartitionDistQueueEntity） */
  DISTRIBUTE_PARTITION_QUEUE(DEFAULT_COLUMN_FAMILY, 12),
  /** 本分区本地统计计数器（部署副本族定义/模版/开始订阅；不进 GLOBAL_COLUMN_FAMILY，也不参与迁移覆盖） */
  BUSINESS_LOCAL_STATS(DEFAULT_COLUMN_FAMILY, 13),

  // 全局数据，引导新分区时迁移(全局分区存在)
  RESOURCE_DEFINITION(GLOBAL_COLUMN_FAMILY, 40),
  DEPLOYMENT(GLOBAL_COLUMN_FAMILY, 41),
  PROCESS_DEFINITION(GLOBAL_COLUMN_FAMILY, 42),
  PROCESS_DEFINITION_KEY_VERSION(GLOBAL_COLUMN_FAMILY, 43),
  PROCESS_DEFINITION_KEY_VERSION_ID(GLOBAL_COLUMN_FAMILY, 44),
  DEPLOYMENT_AND_DEFINITION(GLOBAL_COLUMN_FAMILY, 45),
  PROCESS_DEFINITION_KEY_LASTER_VERSION(GLOBAL_COLUMN_FAMILY, 46),
  START_EVENT_MESSAGE_SUBSCRIPTION(GLOBAL_COLUMN_FAMILY, 47),
  START_EVENT_MESSAGE_SUBSCRIPTION_CORRELATION(GLOBAL_COLUMN_FAMILY, 48),
  START_EVENT_MESSAGE_SUBSCRIPTION_PROCESS_DEFINITION_KEY_CORRELATION(GLOBAL_COLUMN_FAMILY, 49),
  START_EVENT_SIGNAL_SUBSCRIPTION(GLOBAL_COLUMN_FAMILY, 50),
  START_EVENT_SIGNAL_SUBSCRIPTION_CORRELATION(GLOBAL_COLUMN_FAMILY, 51),
  START_EVENT_SIGNAL_SUBSCRIPTION_PROCESS_DEFINITION_KEY_CORRELATION(GLOBAL_COLUMN_FAMILY, 52),
  /** 密钥存储（部署族全局分片：键=租户+密钥名，值含收敛 id/版本/墓碑标记；引擎侧硬闸保证不进任何 sink） */
  SECRET(GLOBAL_COLUMN_FAMILY, 53),
  /** 模板定义（部署族全局分片：按 id 主表 + 租户/模板 key/版本索引 + 最高版本号） */
  TEMPLATE_DEFINITION(GLOBAL_COLUMN_FAMILY, 54),
  TEMPLATE_DEFINITION_KEY_VERSION(GLOBAL_COLUMN_FAMILY, 55),
  TEMPLATE_DEFINITION_KEY_LASTER_VERSION(GLOBAL_COLUMN_FAMILY, 56),
  /** 全局分发已应用水位（全部分区存在，随 GLOBAL_COLUMN_FAMILY 引导快照自动携带，key=0L -> lastAppliedDistSeq） */
  GLOBAL_DIST_WATERMARK(GLOBAL_COLUMN_FAMILY, 57),
  /**
   * 全局条件开始事件订阅主表（随 GLOBAL_COLUMN_FAMILY 跨分区复制）：key = conditionalSubscriptionId ->
   * ConditionalSubscriptionEntity
   */
  START_EVENT_CONDITIONAL_SUBSCRIPTION(GLOBAL_COLUMN_FAMILY, 58),
  /** 全局条件开始事件租户索引：key = (tenantId, conditionalSubscriptionId) -> 空（按 id 升序支持 O(1) 游标分批） */
  START_EVENT_CONDITIONAL_SUBSCRIPTION_TENANT_INDEX(GLOBAL_COLUMN_FAMILY, 59),
  /** 全局条件开始事件定义索引：key = (tenantId, processDefinitionKey, conditionalSubscriptionId) -> 空 */
  START_EVENT_CONDITIONAL_SUBSCRIPTION_PROCESS_DEFINITION_KEY_INDEX(GLOBAL_COLUMN_FAMILY, 60),
  /** 决策定义（部署族全局分片：按 id 主表 + 租户/决策 key/版本索引 + 最高版本号 + versionTag 索引） */
  DECISION_DEFINITION(GLOBAL_COLUMN_FAMILY, 61),
  DECISION_DEFINITION_KEY_VERSION(GLOBAL_COLUMN_FAMILY, 62),
  DECISION_DEFINITION_KEY_LASTER_VERSION(GLOBAL_COLUMN_FAMILY, 63),
  DECISION_DEFINITION_KEY_VERSION_TAG(GLOBAL_COLUMN_FAMILY, 64),
  /** 决策需求定义（部署族全局分片：按 id 主表 + 租户/DRD key/版本索引 + 最高版本号） */
  DECISION_REQUIREMENT_DEFINITION(GLOBAL_COLUMN_FAMILY, 65),
  DECISION_REQUIREMENT_DEFINITION_KEY_VERSION(GLOBAL_COLUMN_FAMILY, 66),
  DECISION_REQUIREMENT_DEFINITION_KEY_LASTER_VERSION(GLOBAL_COLUMN_FAMILY, 67),

  // 本地业务数据，需要进行迁移，如果集群变更(跟随 分区分片 id 变动)
  KEY(LOCAL_COLUMN_FAMILY, 80),
  PROCESS_POSITION(LOCAL_COLUMN_FAMILY, 81),
  SHARD_MAX(LOCAL_COLUMN_FAMILY, 82),
  SHARD(LOCAL_COLUMN_FAMILY, 83),
  SHARD_ALL(LOCAL_COLUMN_FAMILY, 84),
  EXECUTION_INSTANCE(LOCAL_COLUMN_FAMILY, 85),
  EXECUTION_PARENT_INSTANCE(LOCAL_COLUMN_FAMILY, 86),
  EXECUTION_INSTANCE_SEQUENCE_COUNTER(LOCAL_COLUMN_FAMILY, 87),
  PROCESS_INSTANCE(LOCAL_COLUMN_FAMILY, 88),
  VARIABLE(LOCAL_COLUMN_FAMILY, 89),
  USER_TASK(LOCAL_COLUMN_FAMILY, 91),
  INCIDENT(LOCAL_COLUMN_FAMILY, 92),
  INCIDENT_TYPE_MAPPING(LOCAL_COLUMN_FAMILY, 93),
  ASYNC_REQUEST(LOCAL_COLUMN_FAMILY, 94),

  PROCESS_INSTANCE_CHILDREN(LOCAL_COLUMN_FAMILY, 95),

  BATCH(LOCAL_COLUMN_FAMILY, 96),
  JOB(LOCAL_COLUMN_FAMILY, 97),
  TIMER(LOCAL_COLUMN_FAMILY, 98),
  TIMER_START_EVENT(LOCAL_COLUMN_FAMILY, 99),
  TIMER_ACTIVITY(LOCAL_COLUMN_FAMILY, 100),
  TIMER_DUE_DATE(LOCAL_COLUMN_FAMILY, 101),
  DELAY_EVENT_COMMAND(LOCAL_COLUMN_FAMILY, 102),
  HISTORY_CLEANUP(LOCAL_COLUMN_FAMILY, 103),
  HISTORY_CLEANUP_DUE_DATE(LOCAL_COLUMN_FAMILY, 104),
  MESSAGE_SUBSCRIPTION(LOCAL_COLUMN_FAMILY, 105),
  MESSAGE_SUBSCRIPTION_CORRELATION(LOCAL_COLUMN_FAMILY, 106),
  MESSAGE_SUBSCRIPTION_ACTIVITY_INSTANCE_CORRELATION(LOCAL_COLUMN_FAMILY, 107),
  MESSAGE_CORRELATION(LOCAL_COLUMN_FAMILY, 108),

  BATCH_AFTER_RECORD(LOCAL_COLUMN_FAMILY, 109),

  JOB_ACTIVITY(LOCAL_COLUMN_FAMILY, 110),
  JOB_UNACTIVITY(LOCAL_COLUMN_FAMILY, 111),
  SIGNAL_SUBSCRIPTION(LOCAL_COLUMN_FAMILY, 112),
  SIGNAL_SUBSCRIPTION_CORRELATION(LOCAL_COLUMN_FAMILY, 113),
  SIGNAL_SUBSCRIPTION_ACTIVITY_INSTANCE_CORRELATION(LOCAL_COLUMN_FAMILY, 114),
  SIGNAL_CORRELATION(LOCAL_COLUMN_FAMILY, 115),
  SIGNAL_CORRELATION_DETAIL(LOCAL_COLUMN_FAMILY, 116),
  JOB_DEADLINE(LOCAL_COLUMN_FAMILY, 117),
  JOB_CORRELATION(LOCAL_COLUMN_FAMILY, 118),

  DISTRIBUTE_SERIAL(LOCAL_COLUMN_FAMILY, 130),
  DISTRIBUTE_SERIAL_INDEX(LOCAL_COLUMN_FAMILY, 131),
  /** 加签关联列族：原活动实例 id → 加签任务 id（用户任务域） */
  ADD_SIGN_CORRELATION(LOCAL_COLUMN_FAMILY, 132),
  /** 活动定义索引列族：key = 流程定义 id + 活动定义 key + 活动实例 id（value 空），按定义+元素全局检索活动实例 */
  ACTIVITY_DEFINITION_INDEX(LOCAL_COLUMN_FAMILY, 119),
  /** 流程开始事件定时主表（与活动/边界定时 TIMER(98) 隔离，共用 TIMER_DUE_DATE(101)） */
  START_EVENT_TIMER(LOCAL_COLUMN_FAMILY, 120),

  // 历史归档数据（独立物理列族，与活跃数据隔离）：4 类核心实体拆分为独立虚拟列族（为跟踪与历史实例激活铺路）
  /** 历史归档流程实例列族：key = ~实例 id，value = ProcessInstanceRecord 透传帧（全局倒序分页与单查） */
  HISTORY_ARCHIVE_PROCESS_INSTANCE(HISTORY_COLUMN_FAMILY, 133),
  /** 历史归档用户任务列族：key = ~任务 id，value = UserTaskRecord 透传帧（全局倒序分页与单查） */
  HISTORY_ARCHIVE_USER_TASK(HISTORY_COLUMN_FAMILY, 134),
  /** 历史归档实例-用户任务关联列族：key = (实例 id, 任务 id)，value = 空（覆盖加签一活动多任务，支撑实例详情与清理反删） */
  HISTORY_ARCHIVE_PROCESS_USER_TASK(HISTORY_COLUMN_FAMILY, 135),
  /** 历史归档活动实例列族：key = (实例 id, 活动实例 id)，value = ActivityInstanceRecord 透传帧（实例前缀扫与清理驱动） */
  HISTORY_ARCHIVE_ACTIVITY_INSTANCE(HISTORY_COLUMN_FAMILY, 136),
  /** 历史归档变量列族：key = ~作用域 id，value = VariableRecord 透传帧（与活跃 VARIABLE 同构，支持按任意 scopeId 点查） */
  HISTORY_ARCHIVE_VARIABLE(HISTORY_COLUMN_FAMILY, 137),

  /** 本地条件订阅主表：key = conditionalSubscriptionId -> ConditionalSubscriptionEntity */
  CONDITIONAL_SUBSCRIPTION(LOCAL_COLUMN_FAMILY, 138),
  /** 本地条件订阅流程实例索引：key = (processInstanceId, conditionalSubscriptionId) -> 空 */
  CONDITIONAL_SUBSCRIPTION_PROCESS_INSTANCE_INDEX(LOCAL_COLUMN_FAMILY, 139),
  /** 本地条件订阅活动实例索引：key = (activityInstanceId, conditionalSubscriptionId) -> 空 */
  CONDITIONAL_SUBSCRIPTION_ACTIVITY_INSTANCE_INDEX(LOCAL_COLUMN_FAMILY, 140),

  /** 本地补偿订阅主表：key = compensationSubscriptionId -> CompensationSubscriptionEntity */
  COMPENSATION_SUBSCRIPTION(LOCAL_COLUMN_FAMILY, 141),
  /**
   * 本地补偿订阅 LIFO 逆序索引：key = (scopeActivityInstanceId, Long.MAX_VALUE - completionSeq,
   * compensationSubscriptionId) -> 空
   */
  COMPENSATION_SUBSCRIPTION_SCOPE_INDEX(LOCAL_COLUMN_FAMILY, 142),
  /** 本地补偿订阅流程实例清理索引：key = (processInstanceId, compensationSubscriptionId) -> 空 */
  COMPENSATION_SUBSCRIPTION_PROCESS_INSTANCE_INDEX(LOCAL_COLUMN_FAMILY, 143),
  /**
   * 本地补偿订阅在途处理器索引：key = compensationActivityInstanceId -> subscriptionId（O(1) 活动收口拦截，仅 TRIGGERED
   * 存在）
   */
  COMPENSATION_SUBSCRIPTION_HANDLER_INDEX(LOCAL_COLUMN_FAMILY, 144),
  /** 分片级本地业务统计计数器：key 前缀为 shardId，随分片拆分/合并/摘除自动迁移，零重算 */
  BUSINESS_SHARD_STATS(LOCAL_COLUMN_FAMILY, 145),
  ;
  private final PredefinedColumnFamily family;
  private final int virtualFamily;

  BusinessRepositoryColumnFamilies(final PredefinedColumnFamily family, final int virtualFamily) {
    this.family = family;
    this.virtualFamily = virtualFamily;
  }

  @Override
  public int entityFamily() {
    return family.getFamily();
  }

  @Override
  public byte[] entityFamilyName() {
    return family.getColumnFamilyName();
  }

  @Override
  public boolean enableTransfer() {
    return family.isEnableTransfer();
  }

  @Override
  public int virtualFamily() {
    return virtualFamily;
  }

  @Override
  public PredefinedColumnFamily[] allFamily() {
    return PredefinedColumnFamily.values();
  }

  @Override
  public ColumnFamilies[] allVirtualFamilies() {
    return values();
  }

  /**
   * 数据手术（合并/拆分）迁移列族集合：全部本地业务列族与历史归档列族，唯 {@link #PROCESS_POSITION} 除外——它是分区级单行处理水位，
   * 属主是本分区事件日志，被合并方的数值对接收方无意义，覆盖反而损坏接收方自身的水位。
   *
   * <p>KEY 列族（key 生成器）按分片 id 整型直接做 key，donor 与接收方行天然不相交，纯拷贝即完成接收方生成器越过被合并方
   * 已用最大值；SHARD_MAX/SHARD/SHARD_ALL 为预留列族（当前无读写方），空拷贝无害。历史归档列族 key 前半段是实例 id（高位编码分区分片
   * id），与本地业务列族同规则随分区归属迁移。
   */
  public static Set<BusinessRepositoryColumnFamilies> migrationFamilies() {
    return Arrays.stream(values())
        .filter(columnFamily ->
            (columnFamily.family == LOCAL_COLUMN_FAMILY
                    || columnFamily.family == HISTORY_COLUMN_FAMILY)
                && columnFamily != PROCESS_POSITION)
        .collect(Collectors.toUnmodifiableSet());
  }
}
