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
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.store.business.modules.secret.ImmutableSecretRepository;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 密钥删除 API 处理器：门户校验（名非空、存活行存在）→ 新全局 id 作墓碑收敛序 → 写 DELETE 域命令。
 *
 * <p>墓碑取新 id 而非沿用行 id：与并发部署的任何既有 id 严格可比，delete 后晚到的旧分发 全部被拒（防复活），delete 后的新部署（id 更大）正常重建。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretDeleteApiProcessor
    extends SecretApiAbstractProcessor<SecretDeleteRequestRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(SecretDeleteApiProcessor.class);
  private final LogEventWriter writer;
  private final ImmutableSecretRepository secretRepository;
  private final AuthorizationHandler authorization;
  private final SecretRecord secretRecord;

  public SecretDeleteApiProcessor(final LogEventWriter writer) {
    this.writer = writer;
    secretRepository = writer.getRepository().secretRepository();
    authorization = new AuthorizationHandler(writer);
    secretRecord = new SecretRecord();
  }

  @Override
  public void processRecord(final BusinessLogRecord<SecretDeleteRequestRecord> record) {
    LOG.debug("Received SecretDeleteApiProcessor request {}", record.getRequestId());
    final SecretDeleteRequestRecord value = record.getValue();
    final String secretName = value.getSecretName();
    if (StringUtils.isBlank(secretName)) {
      writer.adErrorResponse(record.getRequestId(), 0, "密钥名不能为空");
      return;
    }
    final String tenantId =
        StringUtils.isBlank(value.getTenantId())
            ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
            : value.getTenantId();
    try {
      authorization.checkAdmin("删除密钥");
      authorization.checkTenantMatch(tenantId, "删除密钥");
    } catch (final AuthorizationDeniedException e) {
      writer.adErrorResponse(
          record.getRequestId(), AuthorizationDeniedException.CODE, e.getMessage());
      return;
    }
    // 仓储返回值为复用缓冲——版本号即时消费（标量拷贝），不跨调用持有引用
    final Optional<SecretRecord> current = secretRepository.getSecret(tenantId, secretName);
    if (current.isEmpty()) {
      writer.adErrorResponse(record.getRequestId(), 0, "密钥不存在:" + secretName);
      return;
    }
    final int tombstoneVersion = current.get().getSecretVersion() + 1;
    // 墓碑载荷：值置空（秘密已删，不随墓碑传播），版本沿行递增
    secretRecord.reset();
    secretRecord
        .setSecretId(writer.nextGlobalKey())
        .setSecretName(secretName)
        .setSecretVersion(tombstoneVersion)
        .setUpdateTime(writer.millis())
        .setTenantId(tenantId);
    writer.addCommand(
        secretRecord.getSecretId(), SecretLifeCycle.DELETE, record.getRequestId(), secretRecord);
  }

  @Override
  public CommandApiSecretValueLifeCycle valueLifeCycle() {
    return CommandApiSecretValueLifeCycle.DELETE_REQUEST;
  }
}
