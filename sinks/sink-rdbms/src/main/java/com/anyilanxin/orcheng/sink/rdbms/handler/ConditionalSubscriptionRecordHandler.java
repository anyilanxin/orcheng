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
package com.anyilanxin.orcheng.sink.rdbms.handler;

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.CONDITIONAL_SUBSCRIPTION;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.ConditionalSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.util.List;
import java.util.Set;

/**
 * 条件事件订阅：创建写入全量行，UPDATED 更新 state 与 lastEvaluated，TRIGGERED/CANCELED/DISTRIBUTE_CANCELED 仅更新 state。
 */
public final class ConditionalSubscriptionRecordHandler implements RecordModelHandler {

  private static final Set<ValueLifeCycle> EXPORTABLE =
      Set.of(
          ConditionalSubscriptionLifeCycle.CREATED,
          ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED,
          ConditionalSubscriptionLifeCycle.UPDATED,
          ConditionalSubscriptionLifeCycle.TRIGGERED,
          ConditionalSubscriptionLifeCycle.CANCELED,
          ConditionalSubscriptionLifeCycle.DISTRIBUTE_CANCELED);

  @Override
  public ValueType valueType() {
    return ValueType.CONDITIONAL_SUBSCRIPTION;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return EXPORTABLE.contains(lifecycle);
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final ConditionalSubscriptionRecordValue value =
        (ConditionalSubscriptionRecordValue) record.getValue();
    final ValueLifeCycle state = record.getValueState();
    if (state == ConditionalSubscriptionLifeCycle.CREATED
        || state == ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED) {
      final var model = new ConditionalSubscriptionDbModel();
      model.setConditionalSubscriptionId(value.getConditionalSubscriptionId());
      model.setSubscriptionType(nameOf(value.getSubscriptionType()));
      model.setInterrupting(value.isInterrupting());
      model.setLastEvaluated(value.isLastEvaluated());
      model.setConditionExpression(value.getConditionExpression());
      model.setProcessInstanceId(value.getProcessInstanceId());
      model.setActivityInstanceId(value.getActivityInstanceId());
      model.setProcessDefinitionId(value.getProcessDefinitionId());
      model.setDefinitionKey(value.getProcessDefinitionKey());
      model.setActivityKey(value.getActivityDefinitionKey());
      model.setTenantId(value.getTenantId());
      model.setState(state.name());
      model.setShardId(record.getShardId());
      buffer.offer(
          RowChange.insert(
              CONDITIONAL_SUBSCRIPTION, List.of(value.getConditionalSubscriptionId()), model));
      return;
    }
    final var model = new ConditionalSubscriptionDbModel();
    model.setConditionalSubscriptionId(value.getConditionalSubscriptionId());
    if (state == ConditionalSubscriptionLifeCycle.UPDATED) {
      model.setLastEvaluated(value.isLastEvaluated());
    }
    model.setState(state.name());
    buffer.offer(
        RowChange.update(
            CONDITIONAL_SUBSCRIPTION, List.of(value.getConditionalSubscriptionId()), model));
  }

  private static String nameOf(final Enum<?> state) {
    return state == null ? null : state.name();
  }
}
