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
package com.anyilanxin.orcheng.client.command.conditional.evaluate;

import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceOuterClass;

/** BPMN 2.0.2 条件开始事件外部评估异步受理回执实现。 */
public final class EvaluateConditionalCommandResponseImpl
    implements EvaluateConditionalCommandResponse {
  private final long conditionalEvaluationId;
  private final String tenantId;
  private final String processDefinitionKey;

  public EvaluateConditionalCommandResponseImpl(
      final ConditionalServiceOuterClass.ConditionalEvaluateResponse response) {
    this.conditionalEvaluationId = response.getConditionalEvaluationId();
    this.tenantId = response.getTenantId();
    this.processDefinitionKey = response.getProcessDefinitionKey();
  }

  @Override
  public long getConditionalEvaluationId() {
    return conditionalEvaluationId;
  }

  @Override
  public String getTenantId() {
    return tenantId;
  }

  @Override
  public String getProcessDefinitionKey() {
    return processDefinitionKey;
  }
}
