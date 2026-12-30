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
package com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor;

import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.impl.BpmnModelConstants;
import com.anyilanxin.orcheng.bpm.model.dmn.Dmn;
import com.anyilanxin.orcheng.bpm.model.dmn.DmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.BpmnValidator;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.DmnValidator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.DmnTransformer;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.Loggers;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.engine.bpmn.exception.EngineRollbackException;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.*;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.*;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.ImmutableTemplateDefinitionRepository;
import com.anyilanxin.orcheng.structpack.value.ValueArray;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 部署创建命令处理器：解析流程定义并分发至各分区。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DeploymentCreateProcessor extends LogEventDistributeProcessor<DeploymentRecord> {
  private static final Logger LOG = Loggers.BPMN_LOGGER;
  private static final ObjectMapper TEMPLATE_MAPPER = new ObjectMapper();
  final LogEventWriter writer;
  private final BpmnTransformer bpmnTransformer;
  private final BpmnValidator bpmnValidator;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final ProcessDefinitionBehavior processDefinitionBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final DeploymentCreateResponseRecord response;
  private final DmnTransformer dmnTransformer;
  private final DmnValidator dmnValidator;
  private final ImmutableDmnResourceRepository dmnResource;
  private final ImmutableTemplateDefinitionRepository templateDefinitionRepository;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DeploymentCreateProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    bpmnTransformer = writer.getBpmnTransformer();
    bpmnValidator = writer.getBpmnValidator();

    dmnTransformer = writer.getDmnTransformer();
    dmnValidator = writer.getDmnValidator();
    final ImmutableBusinessRepository repository = writer.getRepository();
    bpmnResource = repository.bpmnResourceRepository();
    dmnResource = repository.dmnResourceRepository();
    templateDefinitionRepository = repository.templateDefinitionRepository();
    final Behavior behavior = writer.behavior();
    processDefinitionBehavior = behavior.processDefinitionBehavior();
    catchEventBehavior = behavior.catchEvent();
    distributeParallelBehavior = behavior.distributeParallelBehavior();
    response = new DeploymentCreateResponseRecord();
  }

  private record VersionKey(String key, String tenantId) {}

  @Override
  public void processRecordNew(final BusinessLogRecord<DeploymentRecord> record) {
    response.reset();
    final long requestId = record.getRequestId();
    final DeploymentRecord deploymentRecord = record.getValue();
    writer.addEvent(
        deploymentRecord.getDeploymentId(),
        DeploymentLifeCycle.CREATED,
        record.getRequestId(),
        deploymentRecord);
    final long activateOn = deploymentRecord.getActivateProcessDefinitionsOn();
    final boolean activation = activateOn == -1 || activateOn < writer.millis();
    final Map<VersionKey, Integer> bpmnVersions = new HashMap<>();
    final Map<VersionKey, Integer> dmnReqVersions = new HashMap<>();
    final Map<VersionKey, Integer> dmnDecisionVersions = new HashMap<>();
    final Map<VersionKey, Integer> templateVersions = new HashMap<>();
    final ValueArray<ResourceDefinitionRecord> resourceDefinitions =
        deploymentRecord.resourceDefinitions();
    for (final ResourceDefinitionRecord resourceDefinition : resourceDefinitions) {
      resourceDefinition.setResourceDefinitionId(writer.nextGlobalKey());
      // 资源定义归属本次部署（模版等资源不经流程/决策定义记录承载部署归属，ListTemplates 直接读本字段）
      resourceDefinition.setDeploymentId(deploymentRecord.getDeploymentId());
      response.addResourceDefinition(resourceDefinition);
      switch (resourceDefinition.getResourceType()) {
        case DMN ->
            transformDmn(
                requestId,
                deploymentRecord,
                resourceDefinition,
                dmnReqVersions,
                dmnDecisionVersions);
        case BPMN ->
            transformBpmn(
                requestId, deploymentRecord, resourceDefinition, activation, bpmnVersions);
        case TEMPLATE ->
            transformTemplate(requestId, deploymentRecord, resourceDefinition, templateVersions);
        default -> {
          writer.adErrorResponse(requestId, -1, "不支持的文件类型");
          throw new EngineRollbackException("不支持的文件类型");
        }
      }
    }
    processDeployment(false, requestId, deploymentRecord);
    distributeParallelBehavior.addDistributeParallel(
        deploymentRecord.getDeploymentId(),
        processRecordDistributeLifeCycle(),
        processRecordDistributeAfterLifeCycle(),
        requestId,
        deploymentRecord);

    response
        .setDeploymentId(deploymentRecord.getDeploymentId())
        .setDeploymentName(deploymentRecord.getDeploymentNameBuffer())
        .setTenantId(deploymentRecord.getTenantIdBuffer());
    // 响应结果
    writer.adResponse(
        CommandApiDeploymentValueLifeCycle.CREATE_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public void processRecordDistribute(final BusinessLogRecord<DeploymentRecord> record) {
    LOG.debug("processRecordDistribute source {}", writer.getShardId());
    final DeploymentRecord deploymentRecord = record.getValue();
    writer.addEvent(
        deploymentRecord.getDeploymentId(),
        DeploymentLifeCycle.CREATED,
        record.getRequestId(),
        deploymentRecord);
    processDeployment(true, record.getRequestId(), deploymentRecord);
    distributeParallelBehavior.distributeParallelAck(record);
  }

  @Override
  public void processRecordDistributeAfter(final BusinessLogRecord<DeploymentRecord> record) {
    final DeploymentRecord deploymentRecord = record.getValue();
    // 处理定时任务激活（仅已激活定义注册定时启动事件，与部署分区一次判定结果一致）
    for (final ProcessDefinitionRecord definitionRecord : deploymentRecord.processDefinitions()) {
      if (definitionRecord.isSuspension()) {
        continue;
      }
      // 注册前版本护栏：防止极端乱序场景下旧版本 CREATE_DISTRIBUTE_AFTER 复活已被新版本覆盖的开始定时
      final ProcessDefinitionRecord latest =
          bpmnResource.get(
              definitionRecord.getProcessDefinitionKey(), definitionRecord.getTenantId());
      if (latest == null
          || latest.getProcessDefinitionId() != definitionRecord.getProcessDefinitionId()) {
        LOG.info(
            "Skip registering start timer for outdated process definition {} (key={}, tenant={},"
                + " latest={})",
            definitionRecord.getProcessDefinitionId(),
            definitionRecord.getProcessDefinitionKey(),
            definitionRecord.getTenantId(),
            latest == null ? "null" : latest.getProcessDefinitionId());
        continue;
      }
      // 阶段二幂等护栏：防止重试 CREATE_DISTRIBUTE_AFTER 重复注册同一定时开始事件
      final var existingStartTimers = new java.util.concurrent.atomic.AtomicBoolean(false);
      writer
          .getRepository()
          .timerEventRepository()
          .visitorStartTimerByTenantAndProcessDefinitionKey(
              definitionRecord.getTenantId(),
              definitionRecord.getProcessDefinitionKey(),
              t -> {
                if (t.getProcessDefinitionId() == definitionRecord.getProcessDefinitionId()) {
                  existingStartTimers.set(true);
                  return false;
                }
                return true;
              });
      if (existingStartTimers.get()) {
        LOG.debug(
            "Start timer already registered for processDefinitionId={}; skipping duplicate"
                + " CREATE_DISTRIBUTE_AFTER",
            definitionRecord.getProcessDefinitionId());
        continue;
      }
      final ProcessDefinitionRuntime processDefinitionCache =
          bpmnResource.getRuntime(definitionRecord.getProcessDefinitionId());
      final BpmnProcess executableProcess = processDefinitionCache.executableProcess();
      processDefinitionBehavior.registerStartTimerEvent(
          definitionRecord, executableProcess.getStartEvents());
    }
    distributeParallelBehavior.distributeParallelAfterAck(record);
  }

  @Override
  public ValueType valueType() {
    return ValueType.DEPLOYMENT;
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return DeploymentLifeCycle.CREATE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return DeploymentLifeCycle.CREATE_DISTRIBUTE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeAfterLifeCycle() {
    return DeploymentLifeCycle.CREATE_DISTRIBUTE_AFTER;
  }

  /**
   * 处理部署资源的存储
   *
   * @param requestId
   * @param deploymentRecord
   */
  private void processDeployment(
      final boolean distribute, final long requestId, final DeploymentRecord deploymentRecord) {
    processResource(distribute, requestId, deploymentRecord.resourceDefinitions());
    processBpmn(distribute, requestId, deploymentRecord.processDefinitions());
    processDmnDecision(distribute, requestId, deploymentRecord.decisionDefinitions());
    processDmnDecisionRequirement(
        distribute, requestId, deploymentRecord.decisionRequirementDefinitions());
    processTemplateDefinition(distribute, requestId, deploymentRecord.templateDefinitions());
  }

  /**
   * 处理模板定义事件（与流程/决策定义同构：部署分区 CREATED，目标分区 CREATED_DISTRIBUTE）
   *
   * @param distribute 是否目标分区分发阶段
   * @param requestId 请求 id
   * @param templateDefinitionRecords 模板定义记录
   */
  private void processTemplateDefinition(
      final boolean distribute,
      final long requestId,
      final ValueArray<TemplateDefinitionRecord> templateDefinitionRecords) {
    for (final TemplateDefinitionRecord templateDefinition : templateDefinitionRecords) {
      writer.addEvent(
          templateDefinition.getTemplateDefinitionId(),
          distribute
              ? TemplateDefinitionLifeCycle.CREATED_DISTRIBUTE
              : TemplateDefinitionLifeCycle.CREATED,
          requestId,
          templateDefinition);
    }
  }

  /**
   * 处理资源
   *
   * @param requestId
   * @param resourceDefinitionRecords
   */
  private void processResource(
      final boolean distribute,
      final long requestId,
      final ValueArray<ResourceDefinitionRecord> resourceDefinitionRecords) {
    for (final ResourceDefinitionRecord resourceDefinition : resourceDefinitionRecords) {
      writer.addEvent(
          resourceDefinition.getResourceDefinitionId(),
          distribute
              ? ResourceDefinitionLifeCycle.CREATED_DISTRIBUTE
              : ResourceDefinitionLifeCycle.CREATED,
          requestId,
          resourceDefinition);
    }
  }

  /**
   * 处理 bpmn
   *
   * @param requestId
   * @param activateProcessDefinitionsOn
   * @param processDefinitionRecords
   */
  private void processBpmn(
      final boolean distribute,
      final long requestId,
      final ValueArray<ProcessDefinitionRecord> processDefinitionRecords) {
    for (final ProcessDefinitionRecord processDefinition : processDefinitionRecords) {
      writer.addEvent(
          processDefinition.getProcessDefinitionId(),
          distribute
              ? ProcessDefinitionLifeCycle.CREATED_DISTRIBUTE
              : ProcessDefinitionLifeCycle.CREATED,
          requestId,
          processDefinition);
      processDefinitionBehavior.cancelRegisterStartEvent(distribute, processDefinition);
      // 激活态已在部署分区 transformBpmn 阶段一次性判定并随 suspension 字段分发，各分区保持一致
      final boolean activation = !processDefinition.isSuspension();
      if (activation) {
        final ProcessDefinitionRuntime executableProcess =
            bpmnResource.getRuntime(processDefinition.getProcessDefinitionId());
        if (distribute) {
          writer.addEvent(
              processDefinition.getProcessDefinitionId(),
              ProcessDefinitionLifeCycle.ACTIVATED_DISTRIBUTE,
              requestId,
              processDefinition);
          processDefinitionBehavior.registerStartEvent(processDefinition);
        } else {
          // 源分区先填充 starterEvents() 再落库 ACTIVATED，确保后续挂起再激活可完整恢复启动订阅
          processDefinitionBehavior.registerStartEvent(
              processDefinition, executableProcess.executableProcess().getStartEvents());
          writer.addEvent(
              processDefinition.getProcessDefinitionId(),
              ProcessDefinitionLifeCycle.ACTIVATED,
              requestId,
              processDefinition);
        }
      } else {
        // 注册流程定义激活服务(此时应该是需要特定时间激活流程定义)
      }
    }
  }

  /**
   * 处理决策定音
   *
   * @param requestId
   * @param processDefinitionRecords
   */
  private void processDmnDecision(
      final boolean distribute,
      final long requestId,
      final ValueArray<DecisionDefinitionRecord> processDefinitionRecords) {
    for (final DecisionDefinitionRecord decisionDefinition : processDefinitionRecords) {
      writer.addEvent(
          decisionDefinition.getDecisionDefinitionId(),
          distribute
              ? DecisionDefinitionLifeCycle.CREATED_DISTRIBUTE
              : DecisionDefinitionLifeCycle.CREATED,
          requestId,
          decisionDefinition);
    }
  }

  /**
   * 处理决定需求
   *
   * @param requestId
   * @param processDefinitionRecords
   */
  private void processDmnDecisionRequirement(
      final boolean distribute,
      final long requestId,
      final ValueArray<DecisionRequirementDefinitionRecord> processDefinitionRecords) {
    for (final DecisionRequirementDefinitionRecord decisionRequirementDefinition :
        processDefinitionRecords) {
      writer.addEvent(
          decisionRequirementDefinition.getDecisionRequirementDefinitionId(),
          distribute
              ? DecisionRequirementDefinitionLifeCycle.CREATED_DISTRIBUTE
              : DecisionRequirementDefinitionLifeCycle.CREATED,
          requestId,
          decisionRequirementDefinition);
    }
  }

  /**
   * 转换为 bpmn
   *
   * @param requestId
   * @param deploymentRecord
   * @param resourceDefinition
   */
  private void transformBpmn(
      final long requestId,
      final DeploymentRecord deploymentRecord,
      final ResourceDefinitionRecord resourceDefinition,
      final boolean activation,
      final Map<VersionKey, Integer> bpmnVersions) {
    final BpmnModelInstance bpmnModelInstance =
        Bpmn.readModelFromBytes(resourceDefinition.getResource());
    final String validate = bpmnValidator.validate(bpmnModelInstance);
    if (validate != null) {
      LOG.error(
          "Bpmn validation failed for deployment {} resource {}: {}",
          deploymentRecord.getDeploymentId(),
          resourceDefinition.getResourceDefinitionName(),
          validate);
      writer.adErrorResponse(requestId, -1, "validate error:" + validate);
      throw new EngineRollbackException("validate error:" + validate);
    }
    final DirectBuffer resourceBuffer = resourceDefinition.getResourceBuffer();
    final DirectBuffer checksum = resourceDefinition.getChecksumBuffer();
    final List<BpmnProcess> executableProcesses =
        bpmnTransformer.transformDefinitions(bpmnModelInstance).stream()
            .filter(BpmnProcess::isExecutable)
            .toList();
    for (final BpmnProcess executableProcess : executableProcesses) {
      final ProcessDefinitionRecord processDefinitionRecord =
          deploymentRecord.processDefinitions().add();
      final Integer historyTimeToLive = executableProcess.getHistoryTimeToLive();
      final int version =
          bpmnVersions.compute(
              new VersionKey(executableProcess.getId(), deploymentRecord.getTenantId()),
              (k, prev) ->
                  prev == null ? bpmnResource.getVersion(k.key(), k.tenantId()) : prev + 1);
      processDefinitionRecord
          .setProcessDefinitionId(writer.nextGlobalKey())
          .setDeploymentId(deploymentRecord.getDeploymentId())
          .setProcessDefinitionName(executableProcess.getName())
          .setProcessDefinitionKey(executableProcess.getId())
          .setProcessDefinitionVersion(version)
          .setResource(resourceBuffer, 0, resourceBuffer.capacity())
          .setChecksum(checksum, 0, checksum.capacity())
          .setSuspension(!activation)
          .setStartable(executableProcess.getNoneStartEvent() != null)
          .setHistoryTimeToLive(
              historyTimeToLive == null
                  ? BpmnModelConstants.DEFAULT_HISTORY_TIME_TO_LIVE
                  : historyTimeToLive)
          .setVersionTag("")
          .setResourceDefinitionId(resourceDefinition.getResourceDefinitionId())
          .setResourceDefinitionName(resourceDefinition.getResourceDefinitionNameBuffer())
          .setExtendedData(resourceDefinition.getExtendedDataBuffer())
          .setTenantId(deploymentRecord.getTenantIdBuffer());
      response.addProcessDefinition(processDefinitionRecord);
    }
  }

  /**
   * 转换为 dmn
   *
   * @param requestId
   * @param deploymentRecord
   * @param resourceDefinition
   */
  private void transformDmn(
      final long requestId,
      final DeploymentRecord deploymentRecord,
      final ResourceDefinitionRecord resourceDefinition,
      final Map<VersionKey, Integer> dmnReqVersions,
      final Map<VersionKey, Integer> dmnDecisionVersions) {
    final DmnModelInstance dmnModelInstance =
        Dmn.readModelFromBytes(resourceDefinition.getResource());
    final String validate = dmnValidator.validate(dmnModelInstance);
    if (validate != null) {
      LOG.error(
          "Dmn validation failed for deployment {} resource {}: {}",
          deploymentRecord.getDeploymentId(),
          resourceDefinition.getResourceDefinitionName(),
          validate);
      writer.adErrorResponse(requestId, -1, "validate error:" + validate);
      throw new EngineRollbackException("validate error:" + validate);
    }
    final DirectBuffer resourceBuffer = resourceDefinition.getResourceBuffer();
    final DirectBuffer checksum = resourceDefinition.getChecksumBuffer();
    final DmnDecisionRequirementsGraph dmnDecisionRequirementsGraph =
        dmnTransformer.transformDefinitions(dmnModelInstance);
    final DecisionRequirementDefinitionRecord decisionRequirementDefinition =
        deploymentRecord.decisionRequirementDefinitions().add();
    final int reqVersion =
        dmnReqVersions.compute(
            new VersionKey(dmnDecisionRequirementsGraph.getKey(), deploymentRecord.getTenantId()),
            (k, prev) ->
                prev == null
                    ? dmnResource.getDecisionRequirementVersion(k.key(), k.tenantId())
                    : prev + 1);
    decisionRequirementDefinition
        .setDecisionRequirementDefinitionId(writer.nextGlobalKey())
        .setDecisionRequirementDefinitionKey(dmnDecisionRequirementsGraph.getKey())
        .setDecisionRequirementDefinitionName(dmnDecisionRequirementsGraph.getName())
        .setDecisionRequirementsVersion(reqVersion)
        .setTenantId(deploymentRecord.getTenantIdBuffer())
        .setDeploymentId(deploymentRecord.getDeploymentId())
        .setResource(resourceBuffer, 0, resourceBuffer.capacity())
        .setChecksum(checksum, 0, checksum.capacity())
        .setResourceDefinitionName(resourceDefinition.getResourceDefinitionNameBuffer())
        .setResourceDefinitionId(resourceDefinition.getResourceDefinitionId())
        .setExtendedData(resourceDefinition.getExtendedDataBuffer());

    response.addDecisionRequirementDefinition(decisionRequirementDefinition);
    for (final DmnDecision dmnDecision : dmnDecisionRequirementsGraph.getDecisions()) {
      final DecisionDefinitionRecord decisionDefinition =
          deploymentRecord.decisionDefinitions().add();
      final int decisionVersion =
          dmnDecisionVersions.compute(
              new VersionKey(dmnDecision.getKey(), deploymentRecord.getTenantId()),
              (k, prev) ->
                  prev == null ? dmnResource.getDecisionVersion(k.key(), k.tenantId()) : prev + 1);
      decisionDefinition
          .setDecisionDefinitionId(writer.nextGlobalKey())
          .setDecisionDefinitionKey(dmnDecision.getKey())
          .setDecisionDefinitionName(dmnDecision.getName())
          .setDecisionDefinitionVersion(decisionVersion)
          .setDecisionRequirementDefinitionId(
              decisionRequirementDefinition.getDecisionRequirementDefinitionId())
          .setDecisionRequirementDefinitionKey(
              decisionRequirementDefinition.getDecisionRequirementDefinitionKeyBuffer())
          .setVersionTag(dmnDecision.getVersionTag() == null ? "" : dmnDecision.getVersionTag())
          .setHistoryTimeToLive(
              dmnDecision.getHistoryTimeToLive() == null ? -1 : dmnDecision.getHistoryTimeToLive())
          .setResource(resourceBuffer, 0, resourceBuffer.capacity())
          .setChecksum(checksum, 0, checksum.capacity())
          .setDeploymentId(deploymentRecord.getDeploymentId())
          .setResourceDefinitionId(resourceDefinition.getResourceDefinitionId())
          .setResourceDefinitionName(resourceDefinition.getResourceDefinitionNameBuffer())
          .setExtendedData(resourceDefinition.getExtendedDataBuffer())
          .setTenantId(deploymentRecord.getTenantIdBuffer());
      response.addDecisionDefinition(decisionDefinition);
    }
  }

  /**
   * 模板转换入口（独立处理链路，为后续模板部署校验扩展预留挂点）：解析模板 JSON、校验必填 模板标识（顶层 {@code
   * id}），生成与流程/决策同构的模板定义记录；失败即报错回滚整个部署。
   *
   * @param requestId 请求 id
   * @param deploymentRecord 部署记录
   * @param resourceDefinition 模板资源定义
   */
  private void transformTemplate(
      final long requestId,
      final DeploymentRecord deploymentRecord,
      final ResourceDefinitionRecord resourceDefinition,
      final Map<VersionKey, Integer> templateVersions) {
    final JsonNode templateJson;
    try {
      templateJson = TEMPLATE_MAPPER.readTree(resourceDefinition.getResource());
      if (templateJson == null || templateJson.isMissingNode() || !templateJson.isObject()) {
        throw new IllegalArgumentException("template must be a JSON object");
      }
    } catch (final JacksonException | IllegalArgumentException e) {
      LOG.error(
          "Template parsing failed for deployment {} resource {}",
          deploymentRecord.getDeploymentId(),
          resourceDefinition.getResourceDefinitionName(),
          e);
      writer.adErrorResponse(requestId, -1, "template parse error:" + e.getMessage());
      throw new EngineRollbackException("template parse error:" + e.getMessage());
    }
    final JsonNode idNode = templateJson.get("id");
    if (idNode == null || !idNode.isString() || idNode.asString().isBlank()) {
      LOG.error(
          "Template missing required 'id' for deployment {} resource {}",
          deploymentRecord.getDeploymentId(),
          resourceDefinition.getResourceDefinitionName());
      writer.adErrorResponse(requestId, -1, "template id is required");
      throw new EngineRollbackException("template id is required");
    }
    final String templateKey = idNode.asString();
    final JsonNode nameNode = templateJson.get("name");
    final String templateName =
        nameNode != null && nameNode.isString() && !nameNode.asString().isBlank()
            ? nameNode.asString()
            : resourceDefinition.getResourceDefinitionName();
    final DirectBuffer resourceBuffer = resourceDefinition.getResourceBuffer();
    final DirectBuffer checksum = resourceDefinition.getChecksumBuffer();
    final TemplateDefinitionRecord templateDefinition =
        deploymentRecord.templateDefinitions().add();
    final int version =
        templateVersions.compute(
            new VersionKey(templateKey, deploymentRecord.getTenantId()),
            (k, prev) ->
                prev == null
                    ? templateDefinitionRepository.getVersion(k.key(), k.tenantId())
                    : prev + 1);
    templateDefinition
        .setTemplateDefinitionId(writer.nextGlobalKey())
        .setDeploymentId(deploymentRecord.getDeploymentId())
        .setTemplateDefinitionKey(templateKey)
        .setTemplateDefinitionName(templateName)
        .setTemplateDefinitionVersion(version)
        .setVersionTag("")
        .setResourceDefinitionId(resourceDefinition.getResourceDefinitionId())
        .setResourceDefinitionName(resourceDefinition.getResourceDefinitionNameBuffer())
        .setChecksum(checksum, 0, checksum.capacity())
        .setResource(resourceBuffer, 0, resourceBuffer.capacity())
        .setExtendedData(resourceDefinition.getExtendedDataBuffer())
        .setTenantId(deploymentRecord.getTenantIdBuffer());
    response.addTemplateDefinition(templateDefinition);
  }
}
