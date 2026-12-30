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
package com.anyilanxin.orcheng.broker.client.business.commandapi.decision.request;

import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiBrokerRequest;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision.CommandApiDecisionValueLifeCycle;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * 独立决策评估请求（默认随机路由到活分区）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class DecisionEvaluateRequest
    extends CommandApiBrokerRequest<DecisionEvaluateRequestRecord> {

  public DecisionEvaluateRequest() {
    super(
        ValueType.DECISION_EVALUATION_API,
        CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST,
        new DecisionEvaluateRequestRecord());
    setPartitionId(RANDOM_PARTITION);
  }

  public DecisionEvaluateRequest setDecisionDefinitionId(final long decisionDefinitionId) {
    getValue().setDecisionDefinitionId(decisionDefinitionId);
    return this;
  }

  public DecisionEvaluateRequest setDecisionDefinitionKey(final String decisionDefinitionKey) {
    getValue().setDecisionDefinitionKey(decisionDefinitionKey);
    return this;
  }

  public DecisionEvaluateRequest setVersion(final int version) {
    getValue().setVersion(version);
    return this;
  }

  public DecisionEvaluateRequest setVersionTag(final String versionTag) {
    getValue().setVersionTag(versionTag);
    return this;
  }

  public DecisionEvaluateRequest setTenantId(final String tenantId) {
    getValue().setTenantId(tenantId);
    return this;
  }

  public DecisionEvaluateRequest setVariables(final Map<String, Object> variables) {
    getValue().setVariables(variables);
    return this;
  }

  public DecisionEvaluateRequest setVariables(final DirectBuffer variables) {
    getValue().setVariables(variables);
    return this;
  }
}
