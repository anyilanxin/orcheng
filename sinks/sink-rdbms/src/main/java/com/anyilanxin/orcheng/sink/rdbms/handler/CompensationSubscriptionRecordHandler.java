/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.sink.rdbms.handler;

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.COMPENSATION_SUBSCRIPTION;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.compensation.CompensationSubscriptionRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.CompensationSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.JsonValues;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.util.List;
import java.util.Set;

/**
 * 补偿订阅：CREATED 写入全量行，TRIGGERED/COMPLETED/CANCELED 更新状态与触发期可变字段（保留审计轨迹，不随 RocksDB 删除而删行；实例级历史清理统一由
 * {@link HistoryCleanupRecordHandler} 执行）。
 */
public final class CompensationSubscriptionRecordHandler implements RecordModelHandler {

  private static final Set<ValueLifeCycle> EXPORTABLE =
      Set.of(
          CompensationSubscriptionLifeCycle.CREATED,
          CompensationSubscriptionLifeCycle.TRIGGERED,
          CompensationSubscriptionLifeCycle.COMPLETED,
          CompensationSubscriptionLifeCycle.CANCELED);

  @Override
  public ValueType valueType() {
    return ValueType.COMPENSATION_SUBSCRIPTION;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return EXPORTABLE.contains(lifecycle);
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final CompensationSubscriptionRecordValue value =
        (CompensationSubscriptionRecordValue) record.getValue();
    final ValueLifeCycle state = record.getValueState();
    if (state == CompensationSubscriptionLifeCycle.CREATED) {
      final var model = new CompensationSubscriptionDbModel();
      model.setCompensationSubscriptionId(value.getCompensationSubscriptionId());
      model.setProcessInstanceId(value.getProcessInstanceId());
      model.setProcessDefinitionId(value.getProcessDefinitionId());
      model.setDefinitionKey(value.getProcessDefinitionKey());
      model.setScopeActivityInstanceId(value.getScopeActivityInstanceId());
      model.setCompensableActivityInstanceId(value.getCompensableActivityInstanceId());
      model.setCompensableActivityDefinitionKey(value.getCompensableActivityDefinitionKey());
      model.setCompensationHandlerId(value.getCompensationHandlerId());
      model.setHandlerType(nameOf(value.getHandlerType()));
      model.setThrowActivityInstanceId(
          value.getThrowActivityInstanceId() > 0 ? value.getThrowActivityInstanceId() : null);
      model.setCompensationActivityInstanceId(
          value.getCompensationActivityInstanceId() > 0
              ? value.getCompensationActivityInstanceId()
              : null);
      model.setCompletionSeq(value.getCompletionSeq());
      model.setWaitForCompletion(value.isWaitForCompletion());
      model.setCancelRollback(value.isCancelRollback());
      model.setVariablesJson(serializeVariables(value));
      model.setTenantId(value.getTenantId());
      model.setState(state.name());
      model.setShardId(record.getShardId());
      buffer.offer(
          RowChange.insert(
              COMPENSATION_SUBSCRIPTION, List.of(value.getCompensationSubscriptionId()), model));
      return;
    }
    final var model = new CompensationSubscriptionDbModel();
    model.setCompensationSubscriptionId(value.getCompensationSubscriptionId());
    if (state == CompensationSubscriptionLifeCycle.TRIGGERED) {
      model.setThrowActivityInstanceId(
          value.getThrowActivityInstanceId() > 0 ? value.getThrowActivityInstanceId() : null);
      model.setCompensationActivityInstanceId(
          value.getCompensationActivityInstanceId() > 0
              ? value.getCompensationActivityInstanceId()
              : null);
      model.setWaitForCompletion(value.isWaitForCompletion());
      model.setCancelRollback(value.isCancelRollback());
      model.setVariablesJson(serializeVariables(value));
    }
    model.setState(state.name());
    buffer.offer(
        RowChange.update(
            COMPENSATION_SUBSCRIPTION, List.of(value.getCompensationSubscriptionId()), model));
  }

  private static String serializeVariables(final CompensationSubscriptionRecordValue value) {
    final var variables = value.getVariables();
    return variables == null || variables.isEmpty() ? null : JsonValues.toJson(variables);
  }

  private static String nameOf(final Enum<?> value) {
    return value == null ? null : value.name();
  }
}
