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
package com.anyilanxin.orcheng.gateway.webapp.controller;

import com.anyilanxin.orcheng.engine.query.business.conditional.ConditionalSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.conditional.ConditionalSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionDetailQueryVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionDetailVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionPageVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkVo;
import com.anyilanxin.orcheng.engine.query.business.instance.ProcessInstanceDetailQueryVo;
import com.anyilanxin.orcheng.engine.query.business.instance.ProcessInstanceDetailVo;
import com.anyilanxin.orcheng.engine.query.business.instance.ProcessInstancePageVo;
import com.anyilanxin.orcheng.engine.query.business.instance.ProcessInstanceQueryVo;
import com.anyilanxin.orcheng.engine.query.business.job.JobPageVo;
import com.anyilanxin.orcheng.engine.query.business.job.JobQueryVo;
import com.anyilanxin.orcheng.engine.query.business.message.MessageSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.message.MessageSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.signal.SignalSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.signal.SignalSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.stats.BusinessStatsQueryVo;
import com.anyilanxin.orcheng.engine.query.business.stats.BusinessStatsVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateDetailQueryVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListQueryVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerPageVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerQueryVo;
import com.anyilanxin.orcheng.engine.query.business.usertask.UserTaskPageVo;
import com.anyilanxin.orcheng.engine.query.business.usertask.UserTaskQueryVo;
import com.anyilanxin.orcheng.gateway.webapp.ConditionalOnWebappEnabled;
import com.anyilanxin.orcheng.gateway.webapp.core.WebappResult;
import com.anyilanxin.orcheng.gateway.webapp.service.WebappBusinessQueryService;
import com.anyilanxin.orcheng.protocol.common.LanguageConstant;
import com.anyilanxin.orcheng.protocol.common.LanguageType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * 业务数据查询接口：流程定义/模版/实例/用户任务/job/消息订阅/信号订阅/定时任务 八域只读查询（cursor 分页 + 值级过滤），
 * 定义、模版与开始事件消息/信号订阅固定路由部署分区，其余显式指定分区，不聚合多分区。 全部只读，写操作（改派/办理等）列二期。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@RestController
@RequestMapping(
    value = "/v1/webapp/business",
    version = "v1",
    produces = MediaType.APPLICATION_JSON_VALUE)
@ConditionalOnWebappEnabled
public class WebappBusinessQueryController {

  /** 流程定义与模版查询固定路由部署分区 */
  private static final int DEPLOYMENT_PARTITION = Protocol.DEPLOYMENT_PARTITION;

  private final WebappBusinessQueryService queryService;

  public WebappBusinessQueryController(final WebappBusinessQueryService queryService) {
    this.queryService = queryService;
  }

  /** 流程定义分页（定义 id 升序，cursor 续扫；不含 XML 大字段） */
  @GetMapping("/definitions")
  public Mono<WebappResult<ProcessDefinitionPageVo>> definitions(
      @RequestParam(name = "after", defaultValue = "0") final long afterDefinitionId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .definitions(
            new ProcessDefinitionQueryVo(
                DEPLOYMENT_PARTITION, afterDefinitionId, limit, tenantId, definitionKey),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 流程定义详情（含 BPMN XML 全文，供图渲染） */
  @GetMapping("/definitions/{definitionId}")
  public Mono<WebappResult<ProcessDefinitionDetailVo>> definitionDetail(
      @PathVariable final long definitionId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .definitionDetail(
            new ProcessDefinitionDetailQueryVo(DEPLOYMENT_PARTITION, definitionId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 已部署模版分页（资源定义 id 倒序，cursor 续扫；模版为全局资源，行含模版 JSON 内容与扩展元数据） */
  @GetMapping("/templates")
  public Mono<WebappResult<TemplateListVo>> templates(
      @RequestParam(name = "after", defaultValue = "0") final long afterResourceDefinitionId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .templates(
            new TemplateListQueryVo(
                DEPLOYMENT_PARTITION, tenantId, afterResourceDefinitionId, limit),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 模版详情（按资源定义 id 单查，供独立预览页直达与刷新） */
  @GetMapping("/templates/{resourceDefinitionId}")
  public Mono<WebappResult<TemplateListVo.Row>> templateDetail(
      @PathVariable final long resourceDefinitionId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .templateDetail(
            new TemplateDetailQueryVo(DEPLOYMENT_PARTITION, resourceDefinitionId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 流程实例分页（实例 id 降序；completed=true 查历史归档、false 查运行中活跃列族） */
  @GetMapping("/instances")
  public Mono<WebappResult<ProcessInstancePageVo>> instances(
      @RequestParam(name = "partitionId") final int partitionId,
      @RequestParam(name = "completed", defaultValue = "false") final boolean completed,
      @RequestParam(name = "after", defaultValue = "0") final long afterInstanceId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "state", required = false) final String state,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .instances(
            new ProcessInstanceQueryVo(
                partitionId, completed, afterInstanceId, limit, state, definitionKey, tenantId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 流程实例详情（基础信息 + 变量 + 流转明细；运行中读活跃、完结读归档） */
  @GetMapping("/instances/{partitionId}/{instanceId}")
  public Mono<WebappResult<ProcessInstanceDetailVo>> instanceDetail(
      @PathVariable final int partitionId,
      @PathVariable final long instanceId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .instanceDetail(
            new ProcessInstanceDetailQueryVo(partitionId, instanceId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 手动清空指定已完结历史流程实例的归档数据（用户触发） */
  @DeleteMapping("/instances/{instanceId}/history")
  public Mono<WebappResult<Void>> deleteInstanceHistory(
      @PathVariable final long instanceId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .deleteInstanceHistory(instanceId, resolveLanguage(languageHeader))
        .thenReturn(WebappResult.ok(null));
  }

  /** 用户任务分页（任务 id 降序；completed=true 查历史归档、false 查活跃任务） */
  @GetMapping("/user-tasks")
  public Mono<WebappResult<UserTaskPageVo>> userTasks(
      @RequestParam(name = "partitionId") final int partitionId,
      @RequestParam(name = "completed", defaultValue = "false") final boolean completed,
      @RequestParam(name = "after", defaultValue = "0") final long afterTaskId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "state", required = false) final String state,
      @RequestParam(name = "assignee", required = false) final String assignee,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .userTasks(
            new UserTaskQueryVo(
                partitionId,
                completed,
                afterTaskId,
                limit,
                state,
                assignee,
                definitionKey,
                tenantId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** job 分页（job id 降序，只查活跃 job） */
  @GetMapping("/jobs")
  public Mono<WebappResult<JobPageVo>> jobs(
      @RequestParam(name = "partitionId") final int partitionId,
      @RequestParam(name = "after", defaultValue = "0") final long afterJobId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "state", required = false) final String state,
      @RequestParam(name = "jobType", required = false) final String jobType,
      @RequestParam(name = "lockOwner", required = false) final String lockOwner,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .jobs(
            new JobQueryVo(partitionId, afterJobId, limit, state, jobType, lockOwner, tenantId),
            resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /** 消息订阅分页（startEvent=true 固定路由部署分区 1；false 须显式指定正整数业务分区） */
  @GetMapping("/message-subscriptions")
  public Mono<WebappResult<MessageSubscriptionPageVo>> messageSubscriptions(
      @RequestParam(name = "startEvent", defaultValue = "true") final boolean startEvent,
      @RequestParam(name = "partitionId", required = false) final Integer partitionId,
      @RequestParam(name = "after", defaultValue = "0") final long afterId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "messageName", required = false) final String messageName,
      @RequestParam(name = "correlationKey", required = false) final String correlationKey,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return Mono.defer(
            () -> {
              final int targetPartition =
                  startEvent ? DEPLOYMENT_PARTITION : requirePositivePartitionId(partitionId);
              return queryService.messageSubscriptions(
                  new MessageSubscriptionQueryVo(
                      targetPartition,
                      startEvent,
                      afterId,
                      limit,
                      messageName,
                      correlationKey,
                      definitionKey,
                      tenantId),
                  resolveLanguage(languageHeader));
            })
        .map(WebappResult::ok);
  }

  /** 信号订阅分页（startEvent=true 固定路由部署分区 1；false 须显式指定正整数业务分区） */
  @GetMapping("/signal-subscriptions")
  public Mono<WebappResult<SignalSubscriptionPageVo>> signalSubscriptions(
      @RequestParam(name = "startEvent", defaultValue = "true") final boolean startEvent,
      @RequestParam(name = "partitionId", required = false) final Integer partitionId,
      @RequestParam(name = "after", defaultValue = "0") final long afterId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "signalName", required = false) final String signalName,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return Mono.defer(
            () -> {
              final int targetPartition =
                  startEvent ? DEPLOYMENT_PARTITION : requirePositivePartitionId(partitionId);
              return queryService.signalSubscriptions(
                  new SignalSubscriptionQueryVo(
                      targetPartition,
                      startEvent,
                      afterId,
                      limit,
                      signalName,
                      definitionKey,
                      tenantId),
                  resolveLanguage(languageHeader));
            })
        .map(WebappResult::ok);
  }

  /** 条件订阅分页（startEvent=true 固定路由部署分区 1；false 须显式指定正整数业务分区） */
  @GetMapping("/conditional-subscriptions")
  public Mono<WebappResult<ConditionalSubscriptionPageVo>> conditionalSubscriptions(
      @RequestParam(name = "startEvent", defaultValue = "true") final boolean startEvent,
      @RequestParam(name = "partitionId", required = false) final Integer partitionId,
      @RequestParam(name = "after", defaultValue = "0") final long afterId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "subscriptionType", required = false) final String subscriptionType,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return Mono.defer(
            () -> {
              final int targetPartition =
                  startEvent ? DEPLOYMENT_PARTITION : requirePositivePartitionId(partitionId);
              return queryService.conditionalSubscriptions(
                  new ConditionalSubscriptionQueryVo(
                      targetPartition,
                      startEvent,
                      afterId,
                      limit,
                      subscriptionType,
                      definitionKey,
                      tenantId),
                  resolveLanguage(languageHeader));
            })
        .map(WebappResult::ok);
  }

  /** 定时器分页（双 Tab 均须显式指定正整数业务分区） */
  @GetMapping("/timers")
  public Mono<WebappResult<TimerPageVo>> timers(
      @RequestParam(name = "partitionId", required = false) final Integer partitionId,
      @RequestParam(name = "startEvent", defaultValue = "true") final boolean startEvent,
      @RequestParam(name = "after", defaultValue = "0") final long afterId,
      @RequestParam(name = "limit", defaultValue = "0") final int limit,
      @RequestParam(name = "state", required = false) final String state,
      @RequestParam(name = "timerType", required = false) final String timerType,
      @RequestParam(name = "elementType", required = false) final String elementType,
      @RequestParam(name = "definitionKey", required = false) final String definitionKey,
      @RequestParam(name = "tenantId", required = false) final String tenantId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return Mono.defer(() ->
            queryService.timers(
                new TimerQueryVo(
                    requirePositivePartitionId(partitionId),
                    startEvent,
                    afterId,
                    limit,
                    state,
                    timerType,
                    elementType,
                    definitionKey,
                    tenantId),
                resolveLanguage(languageHeader)))
        .map(WebappResult::ok);
  }

  /** 全局分发水位（固定路由部署分区 1，返回最新序号及各受管分区确认水位与记账队列积压） */
  @GetMapping("/distribution/watermarks")
  public Mono<WebappResult<DistributionWatermarkVo>> distributionWatermarks(
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return queryService
        .distributionWatermarks(resolveLanguage(languageHeader))
        .map(WebappResult::ok);
  }

  /**
   * 分区级 O(1) 业务统计：definition/template 固定路由部署分区 1；message-subscription/signal-subscription 缺省分区走部署分区
   * 1、指定非 1 业务分区时并行合并部署分区 1 的开始事件统计与目标分区的实例订阅统计（扩容引导仅拷 GLOBAL_COLUMN_FAMILY，开始订阅权威计数在分区
   * 1）；instance/user-task/job/timer 须显式指定正整数业务分区。
   */
  @GetMapping("/stats")
  public Mono<WebappResult<BusinessStatsVo>> stats(
      @RequestParam(name = "domain") final String domain,
      @RequestParam(name = "partitionId", required = false) final Integer partitionId,
      @RequestHeader(name = LanguageConstant.X_ORCHENG_LANGUAGE, required = false)
          final String languageHeader) {
    return Mono.defer(() -> {
          final String normalized =
              domain == null ? "" : domain.trim().toLowerCase(java.util.Locale.ROOT);
          final var language = resolveLanguage(languageHeader);
          final int targetPartition =
              switch (normalized) {
                case "definition", "template" -> DEPLOYMENT_PARTITION;
                case "message-subscription", "signal-subscription" ->
                    partitionId == null
                        ? DEPLOYMENT_PARTITION
                        : requirePositivePartitionId(partitionId);
                default -> requirePositivePartitionId(partitionId);
              };
          final boolean mergeStartFromDeployment =
              ("message-subscription".equals(normalized) || "signal-subscription".equals(normalized))
                  && targetPartition != DEPLOYMENT_PARTITION;
          if (mergeStartFromDeployment) {
            return Mono.zip(
                    queryService.stats(
                        new BusinessStatsQueryVo(targetPartition, normalized), language),
                    queryService.stats(
                        new BusinessStatsQueryVo(DEPLOYMENT_PARTITION, normalized), language))
                .map(
                    tuple -> {
                      final BusinessStatsVo target = tuple.getT1();
                      final BusinessStatsVo deployment = tuple.getT2();
                      final long startEvent = deployment.groups().getOrDefault("startEvent", 0L);
                      final long activity = target.groups().getOrDefault("activity", 0L);
                      final java.util.Map<String, Long> groups = new java.util.LinkedHashMap<>();
                      groups.put("startEvent", startEvent);
                      groups.put("activity", activity);
                      return new BusinessStatsVo(
                          target.domain(),
                          target.partitionId(),
                          target.shardIds(),
                          startEvent + activity,
                          groups,
                          target.states());
                    });
          }
          return queryService.stats(
              new BusinessStatsQueryVo(targetPartition, normalized), language);
        })
        .map(WebappResult::ok);
  }

  /** 业务分区参数显式必填校验：缺参或非正数一律抛 IllegalArgumentException（由 GlobalRestExceptionHandler 转 400） */
  private static int requirePositivePartitionId(final Integer partitionId) {
    if (partitionId == null || partitionId <= 0) {
      throw new IllegalArgumentException("partitionId 必须为正整数: " + partitionId);
    }
    return partitionId;
  }

  /** 请求语言解析：缺头为 UNSET；非法值抛 IllegalArgumentException（错误信封响亮呈现，不静默兜底） */
  private static LanguageType resolveLanguage(final String languageHeader) {
    if (languageHeader == null || languageHeader.isBlank()) {
      return LanguageType.UNSET;
    }
    return LanguageType.fromTag(languageHeader);
  }
}
