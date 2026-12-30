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
package com.anyilanxin.orcheng.client.command.message.correlation;

import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceOuterClass;

public final class MessageCorrelationCommandResponseImpl
    implements MessageCorrelationCommandResponse {
  private final long messageCorrelationId;
  private final String messageName;
  private final String correlationKey;
  private final long processInstanceId;
  private final String tenantId;

  public MessageCorrelationCommandResponseImpl(
      final MessageServiceOuterClass.MessageCorrelationResponse response) {
    this.messageCorrelationId = response.getMessageCorrelationId();
    this.messageName = response.getMessageName();
    this.correlationKey = response.getCorrelationKey();
    this.processInstanceId = response.getProcessInstanceId();
    this.tenantId = response.getTenantId();
  }

  @Override
  public long getMessageKey() {
    return messageCorrelationId;
  }

  @Override
  public long getMessageCorrelationId() {
    return messageCorrelationId;
  }

  @Override
  public String getMessageName() {
    return messageName;
  }

  @Override
  public String getCorrelationKey() {
    return correlationKey;
  }

  @Override
  public long getProcessInstanceId() {
    return processInstanceId;
  }

  @Override
  public String getTenantId() {
    return tenantId;
  }
}
