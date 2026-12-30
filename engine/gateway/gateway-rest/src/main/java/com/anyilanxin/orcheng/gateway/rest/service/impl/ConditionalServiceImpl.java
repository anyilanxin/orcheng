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
package com.anyilanxin.orcheng.gateway.rest.service.impl;

import static com.anyilanxin.orcheng.broker.client.core.BrokerRequest.RANDOM_PARTITION;
import static com.anyilanxin.orcheng.gateway.grpc.utils.RequestUtil.ensureJsonSet;
import static com.anyilanxin.orcheng.gateway.rest.core.BrokerCall.awaitValue;

import com.anyilanxin.orcheng.broker.client.business.client.BusinessCommandClient;
import com.anyilanxin.orcheng.broker.client.business.client.ConditionalClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request.ConditionalEvaluateRequest;
import com.anyilanxin.orcheng.gateway.rest.controller.dto.ConditionalEvaluateDto;
import com.anyilanxin.orcheng.gateway.rest.service.ConditionalService;
import com.anyilanxin.orcheng.gateway.rest.service.vo.ConditionalEvaluateVo;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/** 条件开始事件外部评估业务实现：随机分区异步受理。 */
@Service
public class ConditionalServiceImpl implements ConditionalService {
  private final ConditionalClient conditional;

  public ConditionalServiceImpl(final BusinessCommandClient clients) {
    this.conditional = clients.conditional();
  }

  @Override
  public Mono<ConditionalEvaluateVo> evaluate(final ConditionalEvaluateDto dto) {
    final ConditionalEvaluateRequest request = new ConditionalEvaluateRequest();
    request
        .setTenantId(dto.tenantId())
        .setProcessDefinitionKey(dto.processDefinitionKey())
        .setVariable(ensureJsonSet(dto.variable()))
        .setPartitionId(RANDOM_PARTITION);
    return awaitValue(conditional.evaluateConditional(request), ConditionalServiceImpl::toVo);
  }

  private static ConditionalEvaluateVo toVo(final ConditionalEvaluateResponseRecord value) {
    return new ConditionalEvaluateVo(
        value.getConditionalEvaluationId(), value.getTenantId(), value.getProcessDefinitionKey());
  }
}
