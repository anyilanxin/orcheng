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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.secret.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationDeniedException;
import com.anyilanxin.orcheng.engine.bpmn.authorization.AuthorizationHandler;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.secret.SecretApiAbstractProcessor;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.modules.secret.ImmutableSecretRepository;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 密钥部署 API 处理器：门户校验（名/值非空）→ 全局分片 id 发号 + 版本推导 → 写 DEPLOY 域命令。
 *
 * <p>版本取原始行（含墓碑）version+1——墓碑后的重新部署是新版本覆盖墓碑，语义为重建。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretDeployApiProcessor
    extends SecretApiAbstractProcessor<SecretDeployRequestRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(SecretDeployApiProcessor.class);
  private final LogEventWriter writer;
  private final ImmutableSecretRepository secretRepository;
  private final AuthorizationHandler authorization;
  private final SecretRecord secretRecord;

  public SecretDeployApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    secretRepository = writer.getRepository().secretRepository();
    authorization = new AuthorizationHandler(writer);
    secretRecord = new SecretRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<SecretDeployRequestRecord> record) {
    LOG.debug("Received SecretDeployApiProcessor request {}", record.getRequestId());
    final SecretDeployRequestRecord value = record.getValue();
    final String secretName = value.getSecretName();
    final String secretValue = value.getSecretValue();
    if (StringUtils.isBlank(secretName) || StringUtils.isBlank(secretValue)) {
      writer.adErrorResponse(record.getRequestId(), 0, "密钥名与密钥值均不能为空");
      return;
    }
    final String tenantId =
        StringUtils.isBlank(value.getTenantId())
            ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
            : value.getTenantId();
    try {
      authorization.checkAdmin("部署密钥");
      authorization.checkTenantMatch(tenantId, "部署密钥");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(
          record.getRequestId(), AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    final int nextVersion =
        secretRepository
            .getSecret(tenantId, secretName)
            .map(current -> current.getSecretVersion() + 1)
            .orElse(1);
    secretRecord.reset();
    secretRecord
        .setSecretId(writer.nextGlobalKey())
        .setSecretName(secretName)
        .setSecretValue(secretValue)
        .setSecretVersion(nextVersion)
        .setUpdateTime(writer.millis())
        .setTenantId(tenantId);
    writer.addCommand(
        secretRecord.getSecretId(), SecretLifeCycle.DEPLOY, record.getRequestId(), secretRecord);
  }

  @Override
  public CommandApiSecretValueLifeCycle valueLifeCycle() {
    return CommandApiSecretValueLifeCycle.DEPLOY_REQUEST;
  }
}
