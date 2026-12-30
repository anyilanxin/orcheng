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
package com.anyilanxin.orcheng.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientCall.Listener;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.util.Map;

/**
 * 集中式授权头拦截器：挂在 {@link OrchengClientImpl} 构建的全部 gRPC stub 上，在调用发起线程解析客户端级 {@link
 * AuthorizationTokenProvider} / {@link AuthorizationMetadataProvider}，同时支持通过 {@link
 * CallOptions.Key} 传入命令级显式覆盖。若命令已通过 {@link AuthorizationHeaders#attach} 物化授权头，则直接跳过以避免重复附加。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class AuthorizationHeaderInterceptor implements ClientInterceptor {

  private final OrchengClientConfiguration config;

  AuthorizationHeaderInterceptor(final OrchengClientConfiguration config) {
    this.config = config;
  }

  @Override
  public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
      final MethodDescriptor<ReqT, RespT> method,
      final CallOptions callOptions,
      final Channel next) {
    if (Boolean.TRUE.equals(
        callOptions.getOption(AuthorizationHeaders.AUTHORIZATION_HEADERS_ATTACHED_OPTION))) {
      return next.newCall(method, callOptions);
    }

    String token = callOptions.getOption(AuthorizationHeaders.AUTHORIZATION_TOKEN_OPTION);
    Map<String, Object> metadata =
        callOptions.getOption(AuthorizationHeaders.AUTHORIZATION_METADATA_OPTION);
    if (token == null && config != null && config.getAuthorizationTokenProvider() != null) {
      token = config.getAuthorizationTokenProvider().token();
    }
    if (metadata == null && config != null && config.getAuthorizationMetadataProvider() != null) {
      metadata = config.getAuthorizationMetadataProvider().authorizationMetadata();
    }
    if (token == null && (metadata == null || metadata.isEmpty())) {
      return next.newCall(method, callOptions);
    }

    final String resolvedToken = token;
    final String resolvedMetadataJson =
        (metadata != null && !metadata.isEmpty())
            ? AuthorizationHeaders.serializeMetadata(metadata)
            : null;

    return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(
        next.newCall(method, callOptions)) {
      @Override
      public void start(final Listener<RespT> responseListener, final Metadata headers) {
        if (resolvedMetadataJson != null
            && !headers.containsKey(AuthorizationHeaders.AUTHORIZATION_METADATA_HEADER)) {
          headers.put(AuthorizationHeaders.AUTHORIZATION_METADATA_HEADER, resolvedMetadataJson);
        }
        if (resolvedToken != null
            && !headers.containsKey(AuthorizationHeaders.AUTHORIZATION_HEADER)) {
          headers.put(AuthorizationHeaders.AUTHORIZATION_HEADER, "Bearer " + resolvedToken);
        }
        super.start(responseListener, headers);
      }
    };
  }
}
