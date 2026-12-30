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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ProcessDefinitionBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.delete.DeploymentDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 部署删除命令处理器：级联删除流程定义、DMN 决策/DRD 定义、资源定义并分发至全分区。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DeploymentDeleteProcessor extends LogEventDistributeProcessor<DeploymentRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(DeploymentDeleteProcessor.class);
  final LogEventWriter writer;
  private final ProcessDefinitionBehavior processDefinitionBehavior;
  private final DistributeParallelBehavior distributeParallelBehavior;

  public DeploymentDeleteProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    processDefinitionBehavior = writer.behavior().processDefinitionBehavior();
    distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
  }

  @Override
  public void processRecordNew(final BusinessLogRecord<DeploymentRecord> record) {
    LOG.debug("Received DeploymentDeleteProcessor request {}", record.getRequestId());
    final DeploymentRecord deploymentRecord = record.getValue();
    deleteDeploymentAndDefinitions(false, record);
    if (distributeParallelBehavior != null) {
      distributeParallelBehavior.addDistributeParallel(
          deploymentRecord.getDeploymentId(),
          processRecordDistributeLifeCycle(),
          processRecordDistributeAfterLifeCycle(),
          record.getRequestId(),
          deploymentRecord);
    }
    writer.adResponse(
        CommandApiDeploymentValueLifeCycle.DELETE_RESPONSE,
        record.getRequestId(),
        new DeploymentDeleteResponseRecord());
  }

  @Override
  public void processRecordDistribute(final BusinessLogRecord<DeploymentRecord> record) {
    deleteDeploymentAndDefinitions(true, record);
    if (distributeParallelBehavior != null) {
      distributeParallelBehavior.distributeParallelAck(record);
    }
  }

  @Override
  public void processRecordDistributeAfter(final BusinessLogRecord<DeploymentRecord> record) {
    if (distributeParallelBehavior != null) {
      distributeParallelBehavior.distributeParallelAfterAck(record);
    }
  }

  private void deleteDeploymentAndDefinitions(
      final boolean distribute, final BusinessLogRecord<DeploymentRecord> record) {
    final long requestId = record.getRequestId();
    final DeploymentRecord deployment = record.getValue();
    for (final ProcessDefinitionRecord processDefinition : deployment.processDefinitions()) {
      writer.addEvent(
          processDefinition.getProcessDefinitionId(),
          distribute
              ? ProcessDefinitionLifeCycle.DELETED_DISTRIBUTE
              : ProcessDefinitionLifeCycle.DELETED,
          requestId,
          processDefinition);
      processDefinitionBehavior.cancelRegisterStartEvent(distribute, processDefinition, true);
    }
    for (final DecisionDefinitionRecord decisionDefinition : deployment.decisionDefinitions()) {
      writer.addEvent(
          decisionDefinition.getDecisionDefinitionId(),
          distribute
              ? DecisionDefinitionLifeCycle.DELETED_DISTRIBUTE
              : DecisionDefinitionLifeCycle.DELETED,
          requestId,
          decisionDefinition);
    }
    for (final DecisionRequirementDefinitionRecord drd :
        deployment.decisionRequirementDefinitions()) {
      writer.addEvent(
          drd.getDecisionRequirementDefinitionId(),
          distribute
              ? DecisionRequirementDefinitionLifeCycle.DELETED_DISTRIBUTE
              : DecisionRequirementDefinitionLifeCycle.DELETED,
          requestId,
          drd);
    }
    for (final ResourceDefinitionRecord resource : deployment.resourceDefinitions()) {
      writer.addEvent(
          resource.getResourceDefinitionId(),
          distribute
              ? ResourceDefinitionLifeCycle.DELETED_DISTRIBUTE
              : ResourceDefinitionLifeCycle.DELETED,
          requestId,
          resource);
    }
    for (final TemplateDefinitionRecord template : deployment.templateDefinitions()) {
      writer.addEvent(
          template.getTemplateDefinitionId(),
          distribute
              ? TemplateDefinitionLifeCycle.DELETED_DISTRIBUTE
              : TemplateDefinitionLifeCycle.DELETED,
          requestId,
          template);
    }
    writer.addEvent(
        deployment.getDeploymentId(),
        distribute ? DeploymentLifeCycle.DELETED_DISTRIBUTE : DeploymentLifeCycle.DELETED,
        requestId,
        deployment);
  }

  @Override
  public ValueType valueType() {
    return ValueType.DEPLOYMENT;
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return DeploymentLifeCycle.DELETE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return DeploymentLifeCycle.DELETED_DISTRIBUTE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeAfterLifeCycle() {
    return DeploymentLifeCycle.DELETE_DISTRIBUTE_AFTER;
  }
}
