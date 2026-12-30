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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.deployment.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.deployment.DeploymentApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.delete.DeploymentDeleteRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.ImmutableDeploymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 部署删除 API 处理器：校验部署存在后下发 {@link DeploymentLifeCycle#DELETE} 级联删除命令。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DeploymentDeleteApiProcessor
    extends DeploymentApiAbstractProcessor<DeploymentDeleteRequestRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(DeploymentDeleteApiProcessor.class);
  private final LogEventWriter writer;
  private final ImmutableDeploymentRepository deploymentRepository;
  private final AuthorizationHandler authorizationHandler;

  public DeploymentDeleteApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    this.deploymentRepository = writer.getRepository().deploymentRepository();
    this.authorizationHandler = new AuthorizationHandler(writer);
  }

  @Override
  public void processRecord(final BusinessLogRecord<DeploymentDeleteRequestRecord> record) {
    final long requestId = record.getRequestId();
    final long deploymentId = record.getValue().getDeploymentId();
    LOG.debug(
        "Received DeploymentDeleteApiProcessor request {} for deployment {}",
        requestId,
        deploymentId);
    final DeploymentRecord deployment = deploymentRepository.get(deploymentId, "");
    if (deployment == null) {
      writer.adErrorResponse(requestId, -1, "Deployment not found: " + deploymentId);
      return;
    }
    try {
      authorizationHandler.checkAdmin("删除部署");
      authorizationHandler.checkTenantMatch(deployment.getTenantId(), "删除部署");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(requestId, AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    writer.addCommand(deploymentId, DeploymentLifeCycle.DELETE, requestId, deployment);
  }

  @Override
  public CommandApiDeploymentValueLifeCycle valueLifeCycle() {
    return CommandApiDeploymentValueLifeCycle.DELETE_REQUEST;
  }
}
