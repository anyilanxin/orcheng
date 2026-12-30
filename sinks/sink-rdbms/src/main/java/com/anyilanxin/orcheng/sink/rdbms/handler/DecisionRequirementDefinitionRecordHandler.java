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

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.DECISION_REQUIREMENT_DEFINITION;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.DecisionRequirementDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.JsonValues;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/** 决策需求定义：CREATED 插入 ACTIVE 行，DELETED 更新状态为 DELETED（保留历史审计关联）。 */
public final class DecisionRequirementDefinitionRecordHandler implements RecordModelHandler {

  @Override
  public ValueType valueType() {
    return ValueType.DECISION_REQUIREMENTS;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return lifecycle == DecisionRequirementDefinitionLifeCycle.CREATED
        || lifecycle == DecisionRequirementDefinitionLifeCycle.DELETED;
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final DecisionRequirementDefinitionRecordValue value =
        (DecisionRequirementDefinitionRecordValue) record.getValue();
    final var model = new DecisionRequirementDefinitionDbModel();
    model.setDecisionRequirementDefinitionId(value.getDecisionRequirementDefinitionId());
    if (record.getValueState() == DecisionRequirementDefinitionLifeCycle.DELETED) {
      model.setState("DELETED");
      buffer.offer(
          RowChange.update(
              DECISION_REQUIREMENT_DEFINITION,
              List.of(value.getDecisionRequirementDefinitionId()),
              model));
      return;
    }
    model.setDecisionRequirementDefinitionKey(value.getDecisionRequirementDefinitionKey());
    model.setDecisionRequirementDefinitionName(value.getDecisionRequirementDefinitionName());
    model.setVersion(value.getDecisionRequirementsVersion());
    model.setDeploymentId(value.getDeploymentId());
    model.setResourceDefinitionId(value.getResourceDefinitionId());
    model.setResourceName(value.getResourceDefinitionName());
    model.setChecksum(
        value.getChecksum() == null ? null : HexFormat.of().formatHex(value.getChecksum()));
    model.setResourceContent(
        value.getResource() == null
            ? null
            : new String(value.getResource(), StandardCharsets.UTF_8));
    model.setTenantId(value.getTenantId());
    model.setState("ACTIVE");
    model.setExtendedData(JsonValues.toJson(value.getExtendedData()));
    model.setShardId(record.getShardId());
    buffer.offer(
        RowChange.insert(
            DECISION_REQUIREMENT_DEFINITION,
            List.of(value.getDecisionRequirementDefinitionId()),
            model));
  }
}
