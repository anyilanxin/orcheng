/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
import { api } from '../api';
import type { Broker } from '../types/cluster';

/** 流程定义分页查询请求（字段名与引擎查询处理器请求体一致） */
export interface DefinitionQuery {
  partitionId: number;
  afterDefinitionId: string | number;
  limit: number;
  tenantId?: string;
  definitionKey?: string;
}

export interface DefinitionRow {
  id: number;
  key: string;
  name: string;
  version: number;
  versionTag: string | null;
  tenantId: string | null;
  deploymentId: number;
  historyTimeToTtl: number;
}

export interface DefinitionPage {
  rows: DefinitionRow[];
  nextCursor: number | null;
}

export interface DefinitionDetail {
  id: number;
  key: string;
  name: string;
  version: number;
  versionTag: string | null;
  tenantId: string | null;
  deploymentId: number;
  historyTimeToTtl: number;
  resourceXml: string;
}

/** 已部署模版分页查询请求（模版为引擎全局资源，不指定分区；字段名与引擎查询处理器请求体一致） */
export interface TemplateQuery {
  afterResourceDefinitionId: string | number;
  limit: number;
  tenantId?: string;
}

export interface TemplateRow {
  resourceDefinitionId: number;
  deploymentId: number;
  resourceName: string;
  /** 引擎资源版本字段（当前引擎不为模版资源分配，恒 -1；界面展示以模版 JSON 自身 version 为准） */
  version: number;
  tenantId: string | null;
  /** 模版 JSON 内容（UTF-8 文本） */
  content: string;
  extendedData: Record<string, string>;
}

export interface TemplatePage {
  rows: TemplateRow[];
  nextCursor: number | null;
}

/** 流程实例分页查询请求 */
export interface InstanceQuery {
  partitionId: number;
  completed: boolean;
  afterInstanceId: string | number;
  limit: number;
  state?: string;
  definitionKey?: string;
  tenantId?: string;
}

export interface InstanceRow {
  id: string;
  definitionKey: string | null;
  definitionName: string | null;
  state: string;
  startTime: number;
  endTime: number;
  businessKey: string | null;
  startUser: string | null;
  tenantId: string | null;
}

export interface InstancePage {
  rows: InstanceRow[];
  nextCursor: string | null;
}

export interface InstanceDetail {
  id: string;
  definitionKey: string | null;
  definitionName: string | null;
  definitionId: string;
  state: string;
  completed: boolean;
  startTime: number;
  endTime: number;
  businessKey: string | null;
  startUser: string | null;
  tenantId: string | null;
  variables: VariableScope[];
  activities: ActivityRow[];
  userTasks?: InstanceUserTaskRow[];
  truncated?: boolean;
}

export interface InstanceUserTaskRow {
  id: string;
  activityInstanceId: string;
  taskDefinitionKey: string | null;
  taskDefinitionName: string | null;
  assignee: string | null;
  owner: string | null;
  state: string;
  priority: number;
  startTime: number;
  endTime: number;
  dueDate: number;
  addSignRole: string;
}

export interface VariableScope {
  scopeId: string;
  variables: Record<string, unknown>;
}

export interface ActivityRow {
  id: string;
  activityDefinitionKey: string;
  activityDefinitionName: string | null;
  activityType: string;
  parentActivityInstanceId: string;
  state: string;
  startTime: number;
  endTime: number;
}

/** 用户任务分页查询请求 */
export interface UserTaskQuery {
  partitionId: number;
  completed: boolean;
  afterTaskId: string | number;
  limit: number;
  state?: string;
  assignee?: string;
  definitionKey?: string;
  tenantId?: string;
}

export interface UserTaskRow {
  id: string;
  processInstanceId: string;
  definitionKey: string | null;
  taskDefinitionKey: string | null;
  taskDefinitionName: string | null;
  assignee: string | null;
  owner: string | null;
  state: string;
  priority: number;
  dueDate: number;
  followUpDate: number;
  startTime: number;
  endTime: number;
  tenantId: string | null;
}

export interface UserTaskPage {
  rows: UserTaskRow[];
  nextCursor: string | null;
}

/** job 分页查询请求 */
export interface JobQuery {
  partitionId: number;
  afterJobId: string | number;
  limit: number;
  state?: string;
  jobType?: string;
  lockOwner?: string;
  tenantId?: string;
}

export interface JobRow {
  id: string;
  jobType: string | null;
  state: string;
  retries: number;
  dueDate: number;
  lockExpireTime: number;
  lockOwner: string | null;
  processInstanceId: string;
  activityDefinitionKey: string | null;
  startTime: number;
  deniedReason: string | null;
  tenantId: string | null;
}

export interface JobPage {
  rows: JobRow[];
  nextCursor: string | null;
}

/** 消息订阅分页查询请求（startEvent=true 走部署分区 1；false 须指定业务分区） */
export interface MessageSubscriptionQuery {
  partitionId?: number;
  startEvent: boolean;
  afterId: string | number;
  limit: number;
  messageName?: string;
  correlationKey?: string;
  definitionKey?: string;
  tenantId?: string;
}

export interface MessageSubscriptionRow {
  id: number;
  messageName: string | null;
  messageType: string | null;
  correlationKey: string | null;
  interrupting: boolean;
  processDefinitionId: number;
  processDefinitionKey: string | null;
  processInstanceId: number;
  activityDefinitionKey: string | null;
  activityInstanceId: number;
  tenantId: string | null;
}

export interface MessageSubscriptionPage {
  rows: MessageSubscriptionRow[];
  nextCursor: number | null;
}

/** 信号订阅分页查询请求（startEvent=true 走部署分区 1；false 须指定业务分区） */
export interface SignalSubscriptionQuery {
  partitionId?: number;
  startEvent: boolean;
  afterId: string | number;
  limit: number;
  signalName?: string;
  definitionKey?: string;
  tenantId?: string;
}

export interface SignalSubscriptionRow {
  id: number;
  signalName: string | null;
  signalType: string | null;
  interrupting: boolean;
  processDefinitionId: number;
  processDefinitionKey: string | null;
  processInstanceId: number;
  activityDefinitionKey: string | null;
  activityInstanceId: number;
  tenantId: string | null;
}

export interface SignalSubscriptionPage {
  rows: SignalSubscriptionRow[];
  nextCursor: number | null;
}

/** 定时器分页查询请求（双 Tab 均须显式业务分区） */
export interface TimerQuery {
  partitionId: number;
  startEvent: boolean;
  afterId: string | number;
  limit: number;
  state?: string;
  timerType?: string;
  elementType?: string;
  definitionKey?: string;
  tenantId?: string;
}

export interface TimerRow {
  id: number;
  partitionId: number;
  shardId: number;
  timerElementType: string | null;
  timerType: string | null;
  timerContent: string | null;
  dueDate: number;
  repetitions: number;
  state: string;
  interrupting: boolean;
  processDefinitionId: number;
  processDefinitionKey: string | null;
  processInstanceId: number;
  activityDefinitionKey: string | null;
  activityInstanceId: number;
  startTime: number;
  tenantId: string | null;
}

export interface TimerPage {
  rows: TimerRow[];
  nextCursor: number | null;
}

const QUERY_PARAMS: Record<string, string> = {
  tenantId: 'tenantId',
  definitionKey: 'definitionKey',
  state: 'state',
  assignee: 'assignee',
  jobType: 'jobType',
  lockOwner: 'lockOwner',
  messageName: 'messageName',
  correlationKey: 'correlationKey',
  signalName: 'signalName',
  timerType: 'timerType',
  elementType: 'elementType',
};

/** 过滤字段 → 查询串（空值剔除） */
function filterString(filters: Record<string, string | undefined>): string {
  const params = new URLSearchParams();
  for (const [key, alias] of Object.entries(QUERY_PARAMS)) {
    const value = filters[key]?.trim();
    if (value) {
      params.set(alias, value);
    }
  }
  return params.toString();
}

/** 流程定义分页（部署分区，定义 id 升序 cursor 续扫） */
export function queryDefinitions(query: Omit<DefinitionQuery, 'partitionId'>): Promise<DefinitionPage> {
  return api<DefinitionPage>(`/business/definitions?after=${query.afterDefinitionId}&limit=${query.limit}&${filterString({ tenantId: query.tenantId, definitionKey: query.definitionKey })}`);
}

/** 流程定义详情（含 BPMN XML） */
export function queryDefinitionDetail(definitionId: number): Promise<DefinitionDetail> {
  return api<DefinitionDetail>(`/business/definitions/${definitionId}`);
}

/** 已部署模版分页（资源定义 id 降序 cursor 续扫；行含模版 JSON 内容） */
export function queryTemplates(query: TemplateQuery): Promise<TemplatePage> {
  return api<TemplatePage>(`/business/templates?after=${query.afterResourceDefinitionId}&limit=${query.limit}&${filterString({ tenantId: query.tenantId })}`);
}

/** 已部署模版详情（按资源定义 id 单查，供独立预览页直达与刷新） */
export function queryTemplateDetail(resourceDefinitionId: number): Promise<TemplateRow> {
  return api<TemplateRow>(`/business/templates/${resourceDefinitionId}`);
}

/** 流程实例分页（显式分区） */
export function queryInstances(query: InstanceQuery): Promise<InstancePage> {
  return api<InstancePage>(
    `/business/instances?partitionId=${query.partitionId}&completed=${query.completed}&after=${query.afterInstanceId}&limit=${query.limit}&${filterString({ state: query.state, definitionKey: query.definitionKey, tenantId: query.tenantId })}`,
  );
}

/** 流程实例详情（先归档后活跃双来源） */
export function queryInstanceDetail(partitionId: number, instanceId: string | number): Promise<InstanceDetail> {
  return api<InstanceDetail>(`/business/instances/${partitionId}/${instanceId}`);
}

/** 手动清空指定已完结历史流程实例的归档数据 */
export function deleteInstanceHistory(instanceId: string | number): Promise<void> {
  return api<void>(`/business/instances/${instanceId}/history`, { method: 'DELETE' });
}

/** 用户任务分页（显式分区；completed=false 查活跃、true 查历史归档） */
export function queryUserTasks(query: Omit<UserTaskQuery, 'partitionId'> & { partitionId: number }): Promise<UserTaskPage> {
  return api<UserTaskPage>(
    `/business/user-tasks?partitionId=${query.partitionId}&completed=${query.completed}&after=${query.afterTaskId}&limit=${query.limit}&${filterString({ state: query.state, assignee: query.assignee, definitionKey: query.definitionKey, tenantId: query.tenantId })}`,
  );
}

/** job 分页（显式分区，只查活跃 job） */
export function queryJobs(query: JobQuery): Promise<JobPage> {
  return api<JobPage>(
    `/business/jobs?partitionId=${query.partitionId}&after=${query.afterJobId}&limit=${query.limit}&${filterString({ state: query.state, jobType: query.jobType, lockOwner: query.lockOwner, tenantId: query.tenantId })}`,
  );
}

/** 消息订阅分页（startEvent=true 时不拼接 partitionId，固定路由部署分区 1） */
export function queryMessageSubscriptions(query: MessageSubscriptionQuery): Promise<MessageSubscriptionPage> {
  const part = query.startEvent || query.partitionId == null ? '' : `&partitionId=${query.partitionId}`;
  const filters = filterString({
    messageName: query.messageName,
    correlationKey: query.startEvent ? undefined : query.correlationKey,
    definitionKey: query.definitionKey,
    tenantId: query.tenantId,
  });
  return api<MessageSubscriptionPage>(
    `/business/message-subscriptions?startEvent=${query.startEvent}${part}&after=${query.afterId}&limit=${query.limit}${filters ? `&${filters}` : ''}`,
  );
}

/** 信号订阅分页（startEvent=true 时不拼接 partitionId，固定路由部署分区 1） */
export function querySignalSubscriptions(query: SignalSubscriptionQuery): Promise<SignalSubscriptionPage> {
  const part = query.startEvent || query.partitionId == null ? '' : `&partitionId=${query.partitionId}`;
  const filters = filterString({
    signalName: query.signalName,
    definitionKey: query.definitionKey,
    tenantId: query.tenantId,
  });
  return api<SignalSubscriptionPage>(
    `/business/signal-subscriptions?startEvent=${query.startEvent}${part}&after=${query.afterId}&limit=${query.limit}${filters ? `&${filters}` : ''}`,
  );
}

/** 定时器分页（显式业务分区，startEvent=true 查 START_EVENT_TIMER、false 查 TIMER） */
export function queryTimers(query: TimerQuery): Promise<TimerPage> {
  const filters = filterString({
    state: query.state,
    timerType: query.timerType,
    elementType: query.startEvent ? undefined : query.elementType,
    definitionKey: query.definitionKey,
    tenantId: query.tenantId,
  });
  return api<TimerPage>(
    `/business/timers?partitionId=${query.partitionId}&startEvent=${query.startEvent}&after=${query.afterId}&limit=${query.limit}${filters ? `&${filters}` : ''}`,
  );
}

/** 单个业务分区的全局分发水位与记账队列积压统计 */
export interface PartitionWatermarkRow {
  partitionId: number;
  ackedDistSeq: number;
  syncing: boolean;
  pendingCount: number;
  headDistSeq: number;
}

/** 全局分发水位响应（固定路由部署分区 1） */
export interface DistributionWatermarkVo {
  latestDistSeq: number;
  partitions: PartitionWatermarkRow[];
}

/** 查询部署 1 分区全局分发水位与各受管分区积压状态 */
export function fetchDistributionWatermarks(): Promise<DistributionWatermarkVo> {
  return api<DistributionWatermarkVo>('/business/distribution/watermarks');
}

/** 分区级 O(1) 业务统计域 */
export type BusinessStatsDomain =
  | 'definition'
  | 'template'
  | 'instance'
  | 'user-task'
  | 'job'
  | 'timer'
  | 'message-subscription'
  | 'signal-subscription';

/** 分区级 O(1) 业务统计响应 */
export interface BusinessStatsVo {
  domain: string;
  partitionId: number;
  shardIds: number[];
  total: number;
  groups: Record<string, number>;
  states: Record<string, Record<string, number>>;
}

/** 查询分区级 O(1) 业务统计指标 */
export function queryBusinessStats(
  domain: BusinessStatsDomain,
  partitionId?: number,
): Promise<BusinessStatsVo> {
  const part = partitionId != null ? `&partitionId=${partitionId}` : '';
  return api<BusinessStatsVo>(`/business/stats?domain=${encodeURIComponent(domain)}${part}`);
}

/** 业务分区 id 清单（集群拓扑投影去重升序；分区选择器数据源） */
export function businessPartitionIds(brokers: Broker[]): number[] {
  const ids = new Set<number>();
  for (const broker of brokers) {
    for (const partition of broker.partitions) {
      if (partition.group === 'raft-partition') {
        ids.add(partition.id);
      }
    }
  }
  return Array.from(ids).sort((a, b) => a - b);
}

/** 实例/活动/任务/job/定时器 状态 → 徽章色（运行/完成/触发/终止/取消/超时语义映射） */
export function stateColor(state: string): string {
  if (state === 'COMPLETED' || state === 'TRIGGERED') {
    return 'green';
  }
  if (state === 'TERMINATED' || state === 'CANCELED' || state === 'CANCEL') {
    return 'red';
  }
  if (state === 'SUSPENDED') {
    return 'default';
  }
  if (state === 'TIMEOUT') {
    return 'orange';
  }
  if (state === 'PENDING') {
    return 'gold';
  }
  return 'blue';
}
