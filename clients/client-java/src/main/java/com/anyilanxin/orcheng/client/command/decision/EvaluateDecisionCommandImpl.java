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
package com.anyilanxin.orcheng.client.command.decision;

import com.anyilanxin.orcheng.client.AuthorizationHeaders;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.CommandWithVariables2;
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.JsonMapper;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.RetriableClientFutureImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.DecisionServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.DecisionServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

public final class EvaluateDecisionCommandImpl
    extends CommandWithVariables2<EvaluateDecisionCommandImpl> implements EvaluateDecisionCommand {

  private final DecisionServiceGrpc.DecisionServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private final DecisionServiceOuterClass.EvaluateDecisionRequest.Builder requestBuilder;
  private Duration requestTimeout;

  public EvaluateDecisionCommandImpl(
      final DecisionServiceGrpc.DecisionServiceStub asyncStub,
      final OrchengClientConfiguration config,
      final JsonMapper jsonMapper,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate) {
    super(jsonMapper);
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    this.requestBuilder = DecisionServiceOuterClass.EvaluateDecisionRequest.newBuilder();
    tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    requestTimeout(config.getDefaultRequestTimeout());
  }

  @Override
  protected EvaluateDecisionCommandImpl setVariablesInternal(final String variables) {
    requestBuilder.setVariables(variables);
    return this;
  }

  @Override
  public FinalCommandStep<EvaluateDecisionCommandResponse> requestTimeout(
      final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<EvaluateDecisionCommandResponse> send() {
    final DecisionServiceOuterClass.EvaluateDecisionRequest request = requestBuilder.build();
    final DecisionServiceGrpc.DecisionServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, null, null, config);
    final RetriableClientFutureImpl<
            EvaluateDecisionCommandResponse, DecisionServiceOuterClass.EvaluateDecisionResponse>
        future =
            new RetriableClientFutureImpl<>(
                EvaluateDecisionCommandResponseImpl::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));
    sendGrpcRequest(attached, request, future);
    return future;
  }

  private void sendGrpcRequest(
      final DecisionServiceGrpc.DecisionServiceStub attached,
      final DecisionServiceOuterClass.EvaluateDecisionRequest request,
      final StreamObserver<DecisionServiceOuterClass.EvaluateDecisionResponse> streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .evaluateDecision(request, streamObserver);
  }

  @Override
  public EvaluateDecisionCommand decisionDefinitionId(final long decisionDefinitionId) {
    requestBuilder.setDecisionDefinitionId(decisionDefinitionId);
    return this;
  }

  @Override
  public EvaluateDecisionCommand decisionDefinitionKey(final String decisionDefinitionKey) {
    if (decisionDefinitionKey != null) {
      requestBuilder.setDecisionDefinitionKey(decisionDefinitionKey);
    }
    return this;
  }

  @Override
  public EvaluateDecisionCommand version(final int version) {
    requestBuilder.setVersion(version);
    return this;
  }

  @Override
  public EvaluateDecisionCommand versionTag(final String versionTag) {
    if (versionTag != null) {
      requestBuilder.setVersionTag(versionTag);
    }
    return this;
  }

  @Override
  public EvaluateDecisionCommand tenantId(final String tenantId) {
    if (tenantId != null) {
      requestBuilder.setTenantId(tenantId);
    }
    return this;
  }
}
