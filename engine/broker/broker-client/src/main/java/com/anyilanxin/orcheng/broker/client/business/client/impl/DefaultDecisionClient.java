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
package com.anyilanxin.orcheng.broker.client.business.client.impl;

import com.anyilanxin.orcheng.broker.client.business.client.DecisionClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.decision.request.DecisionEvaluateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateResponseRecord;
import java.util.concurrent.CompletableFuture;

/**
 * 决策评估域命令客户端实现。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class DefaultDecisionClient implements DecisionClient {
  private final BrokerClient brokerClient;

  public DefaultDecisionClient(final BrokerClient brokerClient) {
    this.brokerClient = brokerClient;
  }

  @Override
  public CompletableFuture<BrokerResponse<DecisionEvaluateResponseRecord>> evaluateDecision(
      final DecisionEvaluateRequest request) {
    return brokerClient.sendRequestWithRetry(request);
  }
}
