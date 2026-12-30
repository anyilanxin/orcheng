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
package com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request;

import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.ConditionalAbstractRequest;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;
import java.util.Map;
import org.agrona.DirectBuffer;
import org.apache.commons.lang3.StringUtils;

/** 条件开始事件外部评估请求。 */
public class ConditionalEvaluateRequest
    extends ConditionalAbstractRequest<ConditionalEvaluateRequestRecord> {

  public ConditionalEvaluateRequest() {
    super(
        CommandApiConditionalValueLifeCycle.EVALUATE_REQUEST,
        new ConditionalEvaluateRequestRecord());
  }

  public ConditionalEvaluateRequest setTenantId(final String tenantId) {
    if (StringUtils.isNotBlank(tenantId)) {
      getValue().setTenantId(tenantId);
    }
    return this;
  }

  public ConditionalEvaluateRequest setProcessDefinitionKey(final String processDefinitionKey) {
    if (StringUtils.isNotBlank(processDefinitionKey)) {
      getValue().setProcessDefinitionKey(processDefinitionKey);
    }
    return this;
  }

  public ConditionalEvaluateRequest setVariable(final Map<String, Object> variables) {
    getValue().setVariables(variables);
    return this;
  }

  public ConditionalEvaluateRequest setVariable(final DirectBuffer variables) {
    getValue().setVariables(variables);
    return this;
  }
}
