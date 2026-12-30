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
package com.anyilanxin.orcheng.client.command.secret;

import com.anyilanxin.orcheng.client.AuthorizationHeaders;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.RetriableClientFutureImpl;
import com.anyilanxin.orcheng.client.response.ListSecretsResponse;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public class ListSecretsCommandImpl implements ListSecretsCommand {

  private final SecretServiceOuterClass.ListSecretsRequest.Builder requestBuilder =
      SecretServiceOuterClass.ListSecretsRequest.newBuilder();
  private final SecretServiceGrpc.SecretServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private Duration requestTimeout;

  public ListSecretsCommandImpl(
      final SecretServiceGrpc.SecretServiceStub asyncStub,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final OrchengClientConfiguration config) {
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    requestTimeout = config.getDefaultRequestTimeout();
    requestTimeout(requestTimeout);
  }

  @Override
  public ListSecretsCommand tenantId(final String tenantId) {
    requestBuilder.setTenantId(tenantId);
    return this;
  }

  @Override
  public ListSecretsCommand limit(final int limit) {
    requestBuilder.setLimit(limit);
    return this;
  }

  @Override
  public ListSecretsCommand afterSecretName(final String afterSecretName) {
    if (afterSecretName != null) {
      requestBuilder.setAfterSecretName(afterSecretName);
    }
    return this;
  }

  @Override
  public FinalCommandStep<ListSecretsResponse> requestTimeout(final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<ListSecretsResponse> send() {
    return sendGrpcRequest();
  }

  private RetriableClientFutureImpl<
          ListSecretsResponse, SecretServiceOuterClass.ListSecretsResponse>
      sendGrpcRequest() {
    final SecretServiceOuterClass.ListSecretsRequest request = requestBuilder.build();
    final SecretServiceGrpc.SecretServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, null, null, config);

    final RetriableClientFutureImpl<
            ListSecretsResponse, SecretServiceOuterClass.ListSecretsResponse>
        future =
            new RetriableClientFutureImpl<>(
                ListSecretsResponse::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));

    sendGrpcRequest(attached, request, future);

    return future;
  }

  private void sendGrpcRequest(
      final SecretServiceGrpc.SecretServiceStub attached,
      final SecretServiceOuterClass.ListSecretsRequest request,
      final StreamObserver<SecretServiceOuterClass.ListSecretsResponse> streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .listSecrets(request, streamObserver);
  }
}
