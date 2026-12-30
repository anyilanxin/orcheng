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

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.DECISION_EVALUATION;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.DecisionEvaluationDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.sql.Timestamp;
import java.util.List;

/** 决策评估审计事件：EVALUATED / FAILED 只插不改；关联流程实例者随历史清理删除。 */
public final class DecisionEvaluationRecordHandler implements RecordModelHandler {

  @Override
  public ValueType valueType() {
    return ValueType.DECISION_EVALUATION;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return lifecycle == DecisionEvaluationLifeCycle.EVALUATED
        || lifecycle == DecisionEvaluationLifeCycle.FAILED;
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final DecisionEvaluationRecordValue value = (DecisionEvaluationRecordValue) record.getValue();
    final var model = new DecisionEvaluationDbModel();
    model.setDecisionEvaluationId(value.getDecisionEvaluationId());
    model.setDecisionDefinitionId(
        value.getDecisionDefinitionId() > 0 ? value.getDecisionDefinitionId() : null);
    model.setDecisionDefinitionKey(value.getDecisionDefinitionKey());
    model.setDecisionDefinitionName(value.getDecisionDefinitionName());
    model.setDecisionDefinitionVersion(value.getDecisionDefinitionVersion());
    model.setDecisionRequirementDefinitionId(
        value.getDecisionRequirementDefinitionId() > 0
            ? value.getDecisionRequirementDefinitionId()
            : null);
    model.setDecisionRequirementDefinitionKey(value.getDecisionRequirementDefinitionKey());
    model.setDecisionOutputJson(value.getDecisionOutputJson());
    model.setEvaluatedDecisionsJson(value.getEvaluatedDecisionsJson());
    model.setTraceTruncated(value.isTraceTruncated());
    model.setState(
        value.getState() != null && !value.getState().isBlank()
            ? value.getState()
            : record.getValueState().name());
    model.setFailedDecisionKey(emptyToNull(value.getFailedDecisionKey()));
    model.setEvaluationFailureMessage(emptyToNull(value.getEvaluationFailureMessage()));
    model.setProcessInstanceId(
        value.getProcessInstanceId() > 0 ? value.getProcessInstanceId() : null);
    model.setActivityInstanceId(
        value.getActivityInstanceId() > 0 ? value.getActivityInstanceId() : null);
    model.setProcessDefinitionId(
        value.getProcessDefinitionId() > 0 ? value.getProcessDefinitionId() : null);
    model.setProcessDefinitionKey(emptyToNull(value.getProcessDefinitionKey()));
    model.setActivityDefinitionKey(emptyToNull(value.getActivityDefinitionKey()));
    model.setEvaluationTime(
        value.getEvaluationTime() > 0 ? new Timestamp(value.getEvaluationTime()) : null);
    model.setTenantId(value.getTenantId());
    model.setShardId(record.getShardId());
    buffer.offer(
        RowChange.insert(DECISION_EVALUATION, List.of(value.getDecisionEvaluationId()), model));
  }

  private static String emptyToNull(final String value) {
    return value == null || value.isEmpty() ? null : value;
  }
}
