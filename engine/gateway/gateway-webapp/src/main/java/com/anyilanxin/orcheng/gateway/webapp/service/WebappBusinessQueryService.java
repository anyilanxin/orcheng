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
package com.anyilanxin.orcheng.gateway.webapp.service;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GROUP;

import com.anyilanxin.orcheng.broker.client.business.client.BusinessCommandClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.processinstance.request.ProcessInstanceDeleteHistoryRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.cluster.cluster.AtomixCluster;
import com.anyilanxin.orcheng.cluster.cluster.Member;
import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.engine.query.EngineQueryRequest;
import com.anyilanxin.orcheng.engine.query.EngineQueryResponse;
import com.anyilanxin.orcheng.engine.query.EngineQueryService;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.engine.query.business.conditional.ConditionalSubscriptionPageVo;
import com.anyilanxin.orcheng.engine.query.business.conditional.ConditionalSubscriptionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionDetailQueryVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionDetailVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionPageVo;
import com.anyilanxin.orcheng.engine.query.business.definition.ProcessDefinitionQueryVo;
import com.anyilanxin.orcheng.engine.query.business.distribution.DistributionWatermarkQueryVo;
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
import com.anyilanxin.orcheng.engine.query.business.template.TemplateDetailQueryVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListQueryVo;
import com.anyilanxin.orcheng.engine.query.business.template.TemplateListVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerPageVo;
import com.anyilanxin.orcheng.engine.query.business.timer.TimerQueryVo;
import com.anyilanxin.orcheng.engine.query.business.usertask.UserTaskPageVo;
import com.anyilanxin.orcheng.engine.query.business.usertask.UserTaskQueryVo;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationMetadataContext;
import com.anyilanxin.orcheng.protocol.common.LanguageType;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UserMetadataConstant;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * 业务数据查询转发：经引擎查询统一通道（单一 subject 信封）单播到目标分区 leader 所在 broker（数据真身在 broker 分区
 * RocksDB），本服务只做拓扑路由与信封编解码——流程定义固定路由部署分区，其余查询显式指定分区，一次请求恰打一个分区， 不做跨分区聚合。
 *
 * <p>broker 成员不可达、分区无 leader、查询报错（limit 超上限/分区不归该节点等，信封 fail 携带原因）都直接抛出—— 事实呈现，不做兜底。载荷 JSON 编解码用
 * Jackson 2（关未知字段失败容忍新旧版本混布；broker 侧 Jackson 3 同构信封）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@Service
public class WebappBusinessQueryService {

  /** 查询单播超时 */
  private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(8);

  /** 消息载荷 JSON 编解码（Jackson 2，与 broker 侧 Jackson 3 共享信封字段名契约） */
  private static final ObjectMapper JSON =
      new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

  private final AtomixCluster atomixCluster;
  private final ClusterTopologyService topologyService;
  private final BusinessCommandClient businessCommandClient;

  public WebappBusinessQueryService(
      final AtomixCluster atomixCluster,
      final ClusterTopologyService topologyService,
      final BusinessCommandClient businessCommandClient) {
    this.atomixCluster = atomixCluster;
    this.topologyService = topologyService;
    this.businessCommandClient = businessCommandClient;
  }

  /**
   * 流程定义分页查询（固定路由部署分区）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<ProcessDefinitionPageVo> definitions(
      final ProcessDefinitionQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.PROCESS_DEFINITION_PAGE,
        Protocol.DEPLOYMENT_PARTITION,
        query,
        ProcessDefinitionPageVo.class,
        language);
  }

  /**
   * 流程定义详情（含 BPMN XML，固定路由部署分区）。
   *
   * @param query 详情请求
   * @return 定义详情
   */
  public Mono<ProcessDefinitionDetailVo> definitionDetail(
      final ProcessDefinitionDetailQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.PROCESS_DEFINITION_DETAIL,
        Protocol.DEPLOYMENT_PARTITION,
        query,
        ProcessDefinitionDetailVo.class,
        language);
  }

  /**
   * 已部署模版分页查询（模版为全局资源：字节资源随部署分发全分区本地可得，固定路由部署分区）。
   *
   * @param query 查询请求
   * @return 当页行（含模版 JSON 内容与扩展元数据）与下一页 cursor
   */
  public Mono<TemplateListVo> templates(
      final TemplateListQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.TEMPLATE_LIST,
        Protocol.DEPLOYMENT_PARTITION,
        query,
        TemplateListVo.class,
        language);
  }

  /**
   * 已部署模版详情（按资源定义 id 单查；模版为全局资源，固定路由部署分区）。
   *
   * @param query 详情请求
   * @return 模版行（含模版 JSON 内容与扩展元数据）
   */
  public Mono<TemplateListVo.Row> templateDetail(
      final TemplateDetailQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.TEMPLATE_DETAIL,
        Protocol.DEPLOYMENT_PARTITION,
        query,
        TemplateListVo.Row.class,
        language);
  }

  /**
   * 流程实例分页查询（显式分区；运行中读活跃列族、已完结读历史归档）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<ProcessInstancePageVo> instances(
      final ProcessInstanceQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.PROCESS_INSTANCE_PAGE,
        query.partitionId(),
        query,
        ProcessInstancePageVo.class,
        language);
  }

  /**
   * 流程实例详情（基础信息 + 变量 + 流转明细；先归档后活跃双来源）。
   *
   * @param query 详情请求
   * @return 实例详情
   */
  public Mono<ProcessInstanceDetailVo> instanceDetail(
      final ProcessInstanceDetailQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.PROCESS_INSTANCE_DETAIL,
        query.partitionId(),
        query,
        ProcessInstanceDetailVo.class,
        language);
  }

  /**
   * 手动清空指定已完结历史流程实例（走引擎命令链路，触发源标记为 USER，透传当前登录 ADMIN 会话身份）。
   *
   * @param processInstanceId 已完结流程实例 id
   * @param language 请求语言
   */
  public Mono<Void> deleteInstanceHistory(
      final long processInstanceId, final LanguageType language) {
    if (processInstanceId <= 0) {
      return Mono.error(new IllegalArgumentException("流程实例 id 必须大于 0: " + processInstanceId));
    }
    return ReactiveSecurityContextHolder.getContext()
        .map(SecurityContext::getAuthentication)
        .map(
            auth -> {
              final List<String> groups =
                  auth.getAuthorities().stream()
                      .map(GrantedAuthority::getAuthority)
                      .map(
                          role ->
                              role.startsWith("ROLE_")
                                  ? role.substring("ROLE_".length()).toLowerCase(Locale.ROOT)
                                  : role.toLowerCase(Locale.ROOT))
                      .toList();
              final Map<String, Object> metadata = new LinkedHashMap<>();
              metadata.put(UserMetadataConstant.USER_ID, auth.getName());
              metadata.put(UserMetadataConstant.GROUPS, groups);
              return metadata;
            })
        .defaultIfEmpty(Map.of())
        .flatMap(
            metadata -> {
              final ProcessInstanceDeleteHistoryRequest request =
                  new ProcessInstanceDeleteHistoryRequest(processInstanceId);
              if (language != null && language != LanguageType.UNSET) {
                request.setLanguage(language);
              }
              AuthorizationMetadataContext.attachMetadata(request, metadata);
              return Mono.fromFuture(
                      () ->
                          businessCommandClient
                              .processInstance()
                              .deleteProcessInstanceHistory(request))
                  .flatMap(
                      (final BrokerResponse<?> response) -> {
                        if (!response.isSuccess()) {
                          final String msg = response.message();
                          return Mono.error(
                              new IllegalStateException(
                                  msg != null && !msg.isBlank()
                                      ? msg
                                      : "清空历史流程实例失败(" + response.code() + ")"));
                        }
                        return Mono.empty();
                      });
            });
  }

  /**
   * 用户任务分页查询（显式分区；completed=false 查活跃、true 查已完结历史归档）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<UserTaskPageVo> userTasks(final UserTaskQueryVo query, final LanguageType language) {
    return query(
        QueryTypes.USER_TASK_PAGE, query.partitionId(), query, UserTaskPageVo.class, language);
  }

  /**
   * job 分页查询（显式分区，只查活跃 job）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<JobPageVo> jobs(final JobQueryVo query, final LanguageType language) {
    return query(QueryTypes.JOB_PAGE, query.partitionId(), query, JobPageVo.class, language);
  }

  /**
   * 消息订阅分页查询（startEvent=true 固定路由部署分区 1；false 路由显式业务分区）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<MessageSubscriptionPageVo> messageSubscriptions(
      final MessageSubscriptionQueryVo query, final LanguageType language) {
    final int targetPartition =
        query.startEvent() ? Protocol.DEPLOYMENT_PARTITION : query.partitionId();
    return query(
        QueryTypes.MESSAGE_SUBSCRIPTION_PAGE,
        targetPartition,
        query,
        MessageSubscriptionPageVo.class,
        language);
  }

  /**
   * 信号订阅分页查询（startEvent=true 固定路由部署分区 1；false 路由显式业务分区）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<SignalSubscriptionPageVo> signalSubscriptions(
      final SignalSubscriptionQueryVo query, final LanguageType language) {
    final int targetPartition =
        query.startEvent() ? Protocol.DEPLOYMENT_PARTITION : query.partitionId();
    return query(
        QueryTypes.SIGNAL_SUBSCRIPTION_PAGE,
        targetPartition,
        query,
        SignalSubscriptionPageVo.class,
        language);
  }

  /**
   * 条件订阅分页查询（startEvent=true 固定路由部署分区 1；false 路由显式业务分区）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<ConditionalSubscriptionPageVo> conditionalSubscriptions(
      final ConditionalSubscriptionQueryVo query, final LanguageType language) {
    final int targetPartition =
        query.startEvent() ? Protocol.DEPLOYMENT_PARTITION : query.partitionId();
    return query(
        QueryTypes.CONDITIONAL_SUBSCRIPTION_PAGE,
        targetPartition,
        query,
        ConditionalSubscriptionPageVo.class,
        language);
  }

  /**
   * 定时器分页查询（显式业务分区，startEvent=true 读 START_EVENT_TIMER、false 读 TIMER）。
   *
   * @param query 查询请求
   * @return 当页行与下一页 cursor
   */
  public Mono<TimerPageVo> timers(final TimerQueryVo query, final LanguageType language) {
    return query(QueryTypes.TIMER_PAGE, query.partitionId(), query, TimerPageVo.class, language);
  }

  /**
   * 全局分发水位查询（固定路由部署分区 1）。
   *
   * @param language 请求语言
   * @return 1 分区最新分发序号及各受管业务分区确认水位与记账队列积压统计
   */
  public Mono<DistributionWatermarkVo> distributionWatermarks(final LanguageType language) {
    return query(
        QueryTypes.DISTRIBUTION_WATERMARK,
        Protocol.DEPLOYMENT_PARTITION,
        new DistributionWatermarkQueryVo(Protocol.DEPLOYMENT_PARTITION),
        DistributionWatermarkVo.class,
        language);
  }

  /** 统一信封查询：异步单播发到分区 leader 所在 broker（无阻塞），失败信封转异常（原因必达） */
  private <R> Mono<R> query(
      final String type,
      final int partitionId,
      final Object payload,
      final Class<R> dataType,
      final LanguageType language) {
    return Mono.defer(
        () -> {
          final Member leader = leaderMemberOf(partitionId);
          return Mono.fromFuture(
                  () ->
                      atomixCluster
                          .getCommunicationService()
                          .send(
                              EngineQueryService.SUBJECT,
                              new EngineQueryRequest(
                                  type,
                                  partitionId,
                                  language == null || language == LanguageType.UNSET
                                      ? null
                                      : language.tag(),
                                  payload),
                              WebappBusinessQueryService::encode,
                              WebappBusinessQueryService::decodeEnvelope,
                              leader.id(),
                              QUERY_TIMEOUT))
              .flatMap(
                  response -> {
                    if (!response.success()) {
                      return Mono.error(
                          new IllegalStateException(
                              "引擎查询失败(" + response.code() + "): " + response.message()));
                    }
                    return Mono.just(JSON.convertValue(response.data(), dataType));
                  });
        });
  }

  /** 解析目标分区 leader 所在 broker 成员（无 leader / 成员不可达直接抛） */
  private Member leaderMemberOf(final int partitionId) {
    final MemberId leader =
        topologyService.getPartitionLeader(PartitionId.from(BUSINESS_RAFT_GROUP, partitionId));
    if (leader == null) {
      throw new IllegalStateException("分区暂无 leader: " + partitionId);
    }
    final Member member = atomixCluster.getMembershipService().getMember(leader);
    if (member == null) {
      throw new IllegalStateException("分区 leader 不在成员清单: " + leader.id());
    }
    if (!member.isReachable()) {
      throw new IllegalStateException("分区 leader 不可达: " + leader.id());
    }
    return member;
  }

  private static byte[] encode(final Object value) {
    try {
      return JSON.writeValueAsBytes(value);
    } catch (final com.fasterxml.jackson.core.JsonProcessingException e) {
      throw new IllegalStateException("查询请求序列化失败", e);
    }
  }

  private static EngineQueryResponse decodeEnvelope(final byte[] payload) {
    try {
      return JSON.readValue(payload, EngineQueryResponse.class);
    } catch (final java.io.IOException e) {
      throw new IllegalStateException("查询响应反序列化失败", e);
    }
  }
}
