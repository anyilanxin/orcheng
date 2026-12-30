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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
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
