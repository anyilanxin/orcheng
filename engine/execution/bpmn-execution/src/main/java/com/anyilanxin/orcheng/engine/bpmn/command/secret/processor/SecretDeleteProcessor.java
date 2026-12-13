/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.secret.processor;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.LogEventDistributeProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 密钥删除命令处理器：落点写 DELETED 墓碑事件并分发全分区。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretDeleteProcessor extends LogEventDistributeProcessor<SecretRecord> {
  private static final Logger LOG = LoggerFactory.getLogger(SecretDeleteProcessor.class);
  private final LogEventWriter writer;
  private final DistributeParallelBehavior distributeParallelBehavior;
  private final SecretDeleteResponseRecord response;

  public SecretDeleteProcessor(final LogEventWriter writer) {
    super(writer);
    this.writer = writer;
    distributeParallelBehavior = writer.behavior().distributeParallelBehavior();
    response = new SecretDeleteResponseRecord();
  }

  @Override
  public void processRecordNew(final BusinessLogRecord<SecretRecord> record) {
    response.reset();
    final SecretRecord secretRecord = record.getValue();
    writer.addEvent(
        secretRecord.getSecretId(), SecretLifeCycle.DELETED, record.getRequestId(), secretRecord);
    distributeParallelBehavior.addDistributeParallel(
        secretRecord.getSecretId(),
        SecretLifeCycle.DELETE_DISTRIBUTE,
        record.getRequestId(),
        secretRecord);
    response.setSecretName(secretRecord.getSecretNameBuffer());
    writer.adResponse(
        CommandApiSecretValueLifeCycle.DELETE_RESPONSE, record.getRequestId(), response);
  }

  @Override
  public void processRecordDistribute(final BusinessLogRecord<SecretRecord> record) {
    LOG.debug("Secret delete distribute source {}", writer.getResourceId());
    final SecretRecord secretRecord = record.getValue();
    writer.addEvent(
        secretRecord.getSecretId(), SecretLifeCycle.DELETED, record.getRequestId(), secretRecord);
    distributeParallelBehavior.distributeParallelAck(record);
  }

  @Override
  public ValueType valueType() {
    return ValueType.SECRET;
  }

  @Override
  public ValueLifeCycle processRecordNewLifeCycle() {
    return SecretLifeCycle.DELETE;
  }

  @Override
  public ValueLifeCycle processRecordDistributeLifeCycle() {
    return SecretLifeCycle.DELETE_DISTRIBUTE;
  }
}
