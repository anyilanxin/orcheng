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
import com.anyilanxin.orcheng.client.response.DeleteSecretResponse;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public class DeleteSecretCommandImpl implements DeleteSecretCommand {

  private final SecretServiceOuterClass.DeleteSecretRequest.Builder requestBuilder =
      SecretServiceOuterClass.DeleteSecretRequest.newBuilder();
  private final SecretServiceGrpc.SecretServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private Duration requestTimeout;

  public DeleteSecretCommandImpl(
      final String secretName,
      final SecretServiceGrpc.SecretServiceStub asyncStub,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final OrchengClientConfiguration config) {
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    requestBuilder.setSecretName(secretName);
    tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    requestTimeout = config.getDefaultRequestTimeout();
    requestTimeout(requestTimeout);
  }

  @Override
  public DeleteSecretCommand tenantId(final String tenantId) {
    requestBuilder.setTenantId(tenantId);
    return this;
  }

  @Override
  public FinalCommandStep<DeleteSecretResponse> requestTimeout(final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<DeleteSecretResponse> send() {
    return sendGrpcRequest();
  }

  private RetriableClientFutureImpl<
          DeleteSecretResponse, SecretServiceOuterClass.DeleteSecretResponse>
      sendGrpcRequest() {
    final SecretServiceOuterClass.DeleteSecretRequest request = requestBuilder.build();
    final SecretServiceGrpc.SecretServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, null, null, config);

    final RetriableClientFutureImpl<
            DeleteSecretResponse, SecretServiceOuterClass.DeleteSecretResponse>
        future =
            new RetriableClientFutureImpl<>(
                DeleteSecretResponse::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));

    sendGrpcRequest(attached, request, future);

    return future;
  }

  private void sendGrpcRequest(
      final SecretServiceGrpc.SecretServiceStub attached,
      final SecretServiceOuterClass.DeleteSecretRequest request,
      final StreamObserver<SecretServiceOuterClass.DeleteSecretResponse> streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .deleteSecret(request, streamObserver);
  }
}
