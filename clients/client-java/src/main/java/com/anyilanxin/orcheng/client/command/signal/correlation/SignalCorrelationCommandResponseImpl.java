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
package com.anyilanxin.orcheng.client.command.signal.correlation;

import com.anyilanxin.orcheng.gateway.grpc.service.SignalServiceOuterClass;

public final class SignalCorrelationCommandResponseImpl
    implements SignalCorrelationCommandResponse {
  private final long signalBroadcastId;
  private final String signalName;
  private final long processInstanceId;
  private final String tenantId;

  public SignalCorrelationCommandResponseImpl(
      final SignalServiceOuterClass.SignalCorrelationResponse response) {
    this.signalBroadcastId = response.getSignalBroadcastId();
    this.signalName = response.getSignalName();
    this.processInstanceId = response.getProcessInstanceId();
    this.tenantId = response.getTenantId();
  }

  @Override
  public long getSignalBroadcastId() {
    return signalBroadcastId;
  }

  @Override
  public String getSignalName() {
    return signalName;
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
