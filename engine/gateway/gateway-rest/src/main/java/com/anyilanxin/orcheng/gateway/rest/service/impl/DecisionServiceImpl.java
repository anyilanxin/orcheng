/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.gateway.rest.service.impl;

import static com.anyilanxin.orcheng.gateway.grpc.utils.RequestUtil.ensureJsonSet;
import static com.anyilanxin.orcheng.gateway.rest.core.BrokerCall.awaitValue;

import com.anyilanxin.orcheng.broker.client.business.client.BusinessCommandClient;
import com.anyilanxin.orcheng.broker.client.business.client.DecisionClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.decision.request.DecisionEvaluateRequest;
import com.anyilanxin.orcheng.gateway.rest.controller.dto.DecisionEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.service.DecisionService;
import com.anyilanxin.orcheng.gateway.rest.service.vo.DecisionEvaluateVo;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * 独立决策评估服务实现。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@Service
public class DecisionServiceImpl implements DecisionService {
  private final DecisionClient decisionClient;

  public DecisionServiceImpl(final BusinessCommandClient clients) {
    this.decisionClient = clients.decision();
  }

  @Override
  public Mono<DecisionEvaluateVo> evaluate(final DecisionEvaluateDto dto) {
    final long definitionId = dto.decisionDefinitionId() == null ? 0L : dto.decisionDefinitionId();
    final String definitionKey = dto.decisionDefinitionKey();
    if (definitionId <= 0 && (definitionKey == null || definitionKey.isBlank())) {
      return Mono.error(
          new IllegalArgumentException(
              "decisionDefinitionId 或 decisionDefinitionKey 必须至少提供一个"));
    }
    final DecisionEvaluateRequest request =
        new DecisionEvaluateRequest().setVariables(ensureJsonSet(dto.variables()));
    if (definitionId > 0) {
      request.setDecisionDefinitionId(definitionId);
    }
    if (definitionKey != null && !definitionKey.isBlank()) {
      request.setDecisionDefinitionKey(definitionKey);
    }
    if (dto.version() != null && dto.version() > 0) {
      request.setVersion(dto.version());
    }
    if (dto.versionTag() != null && !dto.versionTag().isBlank()) {
      request.setVersionTag(dto.versionTag());
    }
    final String tenantId =
        dto.tenantId() == null || dto.tenantId().isBlank()
            ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
            : dto.tenantId();
    request.setTenantId(tenantId);
    return awaitValue(decisionClient.evaluateDecision(request), DecisionEvaluateVo::of);
  }
}
