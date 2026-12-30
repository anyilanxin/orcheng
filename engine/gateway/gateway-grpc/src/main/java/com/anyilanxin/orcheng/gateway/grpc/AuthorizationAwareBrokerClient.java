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
package com.anyilanxin.orcheng.gateway.grpc;

import com.anyilanxin.orcheng.broker.client.core.BrokerClient;
import com.anyilanxin.orcheng.broker.client.core.BrokerRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.cluster.config.BrokerTopologyManager;
import com.anyilanxin.orcheng.protocol.common.api.RequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.api.ResponseRecordValue;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 授权元数据注入装饰器（对齐 {@code LanguageAwareBrokerClient}）：在网关各面发送命令前统一把当前调用的授权元数据写入 {@link
 * BrokerRequest}，避免逐个 Service 手工调用 {@code AuthorizationMetadataContext.attachTo} 产生遗漏。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class AuthorizationAwareBrokerClient implements BrokerClient {
  private final BrokerClient delegate;
  private final Supplier<Map<String, Object>> metadataResolver;

  public AuthorizationAwareBrokerClient(
      final BrokerClient delegate, final Supplier<Map<String, Object>> metadataResolver) {
    this.delegate = delegate;
    this.metadataResolver = metadataResolver;
  }

  @Override
  public void close() {
    delegate.close();
  }

  @Override
  public void subscribeJobAvailableNotification(
      final String topic, final Consumer<String> handler) {
    delegate.subscribeJobAvailableNotification(topic, handler);
  }

  @Override
  public void unsubscribeJobAvailableNotification() {
    delegate.unsubscribeJobAvailableNotification();
  }

  @Override
  public BrokerTopologyManager getTopologyManager() {
    return delegate.getTopologyManager();
  }

  @Override
  public <Request extends RequestRecordValue, Response extends ResponseRecordValue>
      CompletableFuture<BrokerResponse<Response>> sendRequest(
          final BrokerRequest<Request> request) {
    stamp(request);
    return delegate.sendRequest(request);
  }

  @Override
  public <Request extends RequestRecordValue, Response extends ResponseRecordValue>
      CompletableFuture<BrokerResponse<Response>> sendRequest(
          final BrokerRequest<Request> request, final Duration requestTimeout) {
    stamp(request);
    return delegate.sendRequest(request, requestTimeout);
  }

  @Override
  public <Request extends RequestRecordValue, Response extends ResponseRecordValue>
      CompletableFuture<BrokerResponse<Response>> sendRequestWithRetry(
          final BrokerRequest<Request> request) {
    stamp(request);
    return delegate.sendRequestWithRetry(request);
  }

  @Override
  public <Request extends RequestRecordValue, Response extends ResponseRecordValue>
      CompletableFuture<BrokerResponse<Response>> sendRequestWithRetry(
          final BrokerRequest<Request> request, final Duration requestTimeout) {
    stamp(request);
    return delegate.sendRequestWithRetry(request, requestTimeout);
  }

  private void stamp(final BrokerRequest<?> request) {
    AuthorizationMetadataContext.attachMetadata(request, metadataResolver.get());
  }
}
