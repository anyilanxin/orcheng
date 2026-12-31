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
package com.anyilanxin.orcheng.engine.query;

/**
 * 引擎查询类型常量（信封路由键，处理器与消费方共用）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class QueryTypes {

  /** 流程定义分页（任意分区可执行——定义经分发全分区可得，消费方随机路由分摊读负载；定义 id 升序 cursor 续扫） */
  public static final String PROCESS_DEFINITION_PAGE = "process-definition-page";

  /** 流程定义详情（部署分区，含 BPMN XML） */
  public static final String PROCESS_DEFINITION_DETAIL = "process-definition-detail";

  /** 流程实例分页（显式分区；completed=true 历史归档 / false 运行中） */
  public static final String PROCESS_INSTANCE_PAGE = "process-instance-page";

  /** 流程实例详情（显式分区；先归档后活跃双来源） */
  public static final String PROCESS_INSTANCE_DETAIL = "process-instance-detail";

  /** 用户任务分页（显式分区，只查活跃任务） */
  public static final String USER_TASK_PAGE = "user-task-page";

  /** job 分页（显式分区，只查活跃 job） */
  public static final String JOB_PAGE = "job-page";

  /** 流程元素分页（任意分区可执行——元素静态信息随定义分发全分区可得；单定义内元素 id 字典序 cursor 续扫） */
  public static final String PROCESS_ELEMENT_PAGE = "process-element-page";

  /** 活动实例分页（按流程定义 + 活动定义 key 滚动扫描；实例按 key 分区分布，消费方拓扑轮询全分区聚合） */
  public static final String ACTIVITY_INSTANCE_PAGE = "activity-instance-page";

  /** 密钥取值（任意分区可执行——密钥经分发全分区可得，消费方随机路由分摊读负载） */
  public static final String SECRET_GET = "secret-get";

  /** 密钥列表（任意分区可执行——同取值；租户内名字字典序 cursor 续扫，只回名字与元数据） */
  public static final String SECRET_LIST = "secret-list";

  /** 已部署模版列表（任意分区可执行——字节资源随部署分发全分区可得；资源定义 id 倒序游标续扫） */
  public static final String TEMPLATE_LIST = "template-list";

  /** 已部署模版详情（任意分区可执行——同取值；按资源定义 id 单查，行含模版 JSON 内容与扩展元数据） */
  public static final String TEMPLATE_DETAIL = "template-detail";

  /** 消息订阅分页（startEvent=true 走部署分区全局列族；false 走显式业务分区活动列族；id 降序 cursor 续扫） */
  public static final String MESSAGE_SUBSCRIPTION_PAGE = "message-subscription-page";

  /** 信号订阅分页（startEvent=true 走部署分区全局列族；false 走显式业务分区活动列族；id 降序 cursor 续扫） */
  public static final String SIGNAL_SUBSCRIPTION_PAGE = "signal-subscription-page";

  /** 条件订阅分页（startEvent=true 走部署分区全局列族；false 走显式业务分区活动列族；id 降序 cursor 续扫） */
  public static final String CONDITIONAL_SUBSCRIPTION_PAGE = "conditional-subscription-page";

  /** 补偿订阅分页（显式业务分区本地列族；id 降序 cursor 续扫） */
  public static final String COMPENSATION_SUBSCRIPTION_PAGE = "compensation-subscription-page";

  /** 定时器分页（显式业务分区；startEvent=true 读 START_EVENT_TIMER、false 读 TIMER；id 降序 cursor 续扫） */
  public static final String TIMER_PAGE = "timer-page";

  /** 全局分发水位（固定路由部署分区 1；返回 latestDistSeq 与各受管业务分区确认水位及记账队列积压统计） */
  public static final String DISTRIBUTION_WATERMARK = "distribution-watermark";

  /** 决策定义分页（任意分区可执行——定义经部署分发全分区可得；定义 id 升序 cursor 续扫） */
  public static final String DECISION_DEFINITION_PAGE = "decision-definition-page";

  /** 决策定义详情（部署分区，含 DMN XML 与元数据） */
  public static final String DECISION_DEFINITION_DETAIL = "decision-definition-detail";

  /** 决策需求定义分页（任意分区可执行——DRD 经部署分发全分区可得；定义 id 升序 cursor 续扫） */
  public static final String DECISION_REQUIREMENT_PAGE = "decision-requirement-page";

  /** 决策需求定义详情（部署分区，含 DMN XML 全文） */
  public static final String DECISION_REQUIREMENT_DETAIL = "decision-requirement-detail";

  /** 分区级 O(1) 业务统计（按 domain 读取 BUSINESS_SHARD_STATS / BUSINESS_LOCAL_STATS 计数） */
  public static final String BUSINESS_STATS = "business-stats";

  private QueryTypes() {}
}
