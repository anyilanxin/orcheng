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
package com.anyilanxin.orcheng.client.command.deployment;

import com.anyilanxin.orcheng.client.AuthorizationHeaders;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.RetriableClientFutureImpl;
import com.anyilanxin.orcheng.client.response.ListTemplatesResponse;
import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public class ListTemplatesCommandImpl implements ListTemplatesCommand {

  private final DeploymentServiceOuterClass.ListTemplatesRequest.Builder requestBuilder =
      DeploymentServiceOuterClass.ListTemplatesRequest.newBuilder();
  private final DeploymentServiceGrpc.DeploymentServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private Duration requestTimeout;

  public ListTemplatesCommandImpl(
      final DeploymentServiceGrpc.DeploymentServiceStub asyncStub,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final OrchengClientConfiguration config) {
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    requestTimeout = config.getDefaultRequestTimeout();
  }

  @Override
  public ListTemplatesCommand tenantId(final String tenantId) {
    requestBuilder.setTenantId(tenantId);
    return this;
  }

  @Override
  public ListTemplatesCommand limit(final int limit) {
    requestBuilder.setLimit(limit);
    return this;
  }

  @Override
  public ListTemplatesCommand afterResourceDefinitionId(final long afterResourceDefinitionId) {
    requestBuilder.setAfterResourceDefinitionId(afterResourceDefinitionId);
    return this;
  }

  @Override
  public FinalCommandStep<ListTemplatesResponse> requestTimeout(final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<ListTemplatesResponse> send() {
    final DeploymentServiceOuterClass.ListTemplatesRequest request = requestBuilder.build();
    final DeploymentServiceGrpc.DeploymentServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, null, null, config);
    final RetriableClientFutureImpl<
            ListTemplatesResponse, DeploymentServiceOuterClass.ListTemplatesResponse>
        future =
            new RetriableClientFutureImpl<>(
                ListTemplatesResponse::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));
    sendGrpcRequest(attached, request, future);
    return future;
  }

  private void sendGrpcRequest(
      final DeploymentServiceGrpc.DeploymentServiceStub attached,
      final DeploymentServiceOuterClass.ListTemplatesRequest request,
      final StreamObserver<DeploymentServiceOuterClass.ListTemplatesResponse> streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .listTemplates(request, streamObserver);
  }
}
