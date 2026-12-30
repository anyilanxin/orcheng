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
package com.anyilanxin.orcheng.engine.bpmn.command.secret.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 密钥部署命令处理器：落点写 DEPLOYED 事件并分发全分区（目标分区写 DEPLOYED + ACK）。
 *
 * <p>无 after 阶段（部署无定时器等收尾工作）；一致性由各分区 applier 的收敛规则保证。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretDeployProcessor extends LogEventDistributeProcessor<SecretRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(SecretDeployProcessor.class);
  private final LogEventWriter writer;
  private final DistributeParallelBehavior distributeParallelBehavior;
  private final SecretDeployResponseRecord response;

  public SecretDeployProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
    response = new SecretDeployResponseRecord();
  }

  @Override
  public void processRecordNew(final BusinessLogRecord<SecretRecord> record) {
    response.reset();
    final SecretRecord secretRecord = record.getValue();
    writer.addEvent(
        secretRecord.getSecretId(), SecretLifeCycle.DEPLOYED, record.getRequestId(), secretRecord);
    distributeParallelBehavior.addDistributeParallel(
        secretRecord.getSecretId(),
        SecretLifeCycle.DEPLOY_DISTRIBUTE,
        record.getRequestId(),
        secretRecord);
    response
        .setSecretId(secretRecord.getSecretId())
        .setSecretName(secretRecord.getSecretNameBuffer())
        .setSecretVersion(secretRecord.getSecretVersion());
    writer.adResponse(
        CommandApiSecretValueLifeCycle.DEPLOY_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public void processRecordDistribute(final BusinessLogRecord<SecretRecord> record) {
    LOG.debug("Secret deploy distribute source {}", writer.getShardId());
    final SecretRecord secretRecord = record.getValue();
    writer.addEvent(
        secretRecord.getSecretId(), SecretLifeCycle.DEPLOYED, record.getRequestId(), secretRecord);
    distributeParallelBehavior.distributeParallelAck(record);
  }

  @Override
  public ValueType valueType() {
    return ValueType.SECRET;
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return SecretLifeCycle.DEPLOY;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return SecretLifeCycle.DEPLOY_DISTRIBUTE;
  }
}
