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
package com.anyilanxin.orcheng.broker.client.business.client;

import com.anyilanxin.orcheng.broker.client.business.commandapi.conditional.request.ConditionalEvaluateRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateResponseRecord;
import java.util.concurrent.CompletableFuture;

/** 条件事件域命令客户端。 */
public interface ConditionalClient {
  /** 触发条件开始事件无状态外部评估（异步受理回执）。 */
  CompletableFuture<BrokerResponse<ConditionalEvaluateResponseRecord>> evaluateConditional(
      ConditionalEvaluateRequest request);
}
