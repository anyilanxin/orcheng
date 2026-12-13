/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.broker.client.business.client.impl;

import com.anyilanxin.orcheng.broker.client.business.client.SecretClient;
import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeleteRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeployRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployResponseRecord;
import java.util.concurrent.CompletableFuture;

/**
 * 密钥域命令客户端实现。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class DefaultSecretClient implements SecretClient {
  private final BrokerClient brokerClient;

  public DefaultSecretClient(final BrokerClient brokerClient) {
    this.brokerClient = brokerClient;
  }

  @Override
  public CompletableFuture<BrokerResponse<SecretDeployResponseRecord>> deploySecret(
      final SecretDeployRequest request) {
    return brokerClient.sendRequestWithRetry(request);
  }

  @Override
  public CompletableFuture<BrokerResponse<SecretDeleteResponseRecord>> deleteSecret(
      final SecretDeleteRequest request) {
    return brokerClient.sendRequestWithRetry(request);
  }
}
