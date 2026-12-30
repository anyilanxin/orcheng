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
package com.anyilanxin.orcheng.client.command.conditional.evaluate;

import com.anyilanxin.orcheng.client.AuthorizationHeaders;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.CommandWithVariables2;
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.JsonMapper;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.RetriableClientFutureImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/** BPMN 2.0.2 条件开始事件无状态外部评估命令实现。 */
public final class EvaluateConditionalCommandImpl
    extends CommandWithVariables2<EvaluateConditionalCommandImpl>
    implements EvaluateConditionalCommand {
  private final ConditionalServiceGrpc.ConditionalServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private final ConditionalServiceOuterClass.ConditionalEvaluateRequest.Builder requestBuilder;
  private Duration requestTimeout;

  public EvaluateConditionalCommandImpl(
      final ConditionalServiceGrpc.ConditionalServiceStub asyncStub,
      final OrchengClientConfiguration config,
      final JsonMapper jsonMapper,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate) {
    super(jsonMapper);
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    this.requestBuilder = ConditionalServiceOuterClass.ConditionalEvaluateRequest.newBuilder();
    tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    requestTimeout(config.getDefaultRequestTimeout());
  }

  @Override
  public EvaluateConditionalCommand processDefinitionKey(final String processDefinitionKey) {
    if (processDefinitionKey != null) {
      requestBuilder.setProcessDefinitionKey(processDefinitionKey);
    }
    return this;
  }

  @Override
  public EvaluateConditionalCommand tenantId(final String tenantId) {
    if (tenantId != null) {
      requestBuilder.setTenantId(tenantId);
    }
    return this;
  }

  @Override
  protected EvaluateConditionalCommandImpl setVariablesInternal(final String variables) {
    if (variables != null) {
      requestBuilder.setVariable(variables);
    }
    return this;
  }

  @Override
  public FinalCommandStep<EvaluateConditionalCommandResponse> requestTimeout(
      final Duration requestTimeout) {
    if (requestTimeout == null || requestTimeout.isNegative() || requestTimeout.isZero()) {
      throw new IllegalArgumentException("requestTimeout must be positive");
    }
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<EvaluateConditionalCommandResponse> send() {
    final ConditionalServiceOuterClass.ConditionalEvaluateRequest request = requestBuilder.build();
    final RetriableClientFutureImpl<
            EvaluateConditionalCommandResponse,
            ConditionalServiceOuterClass.ConditionalEvaluateResponse>
        future =
            new RetriableClientFutureImpl<>(
                EvaluateConditionalCommandResponseImpl::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(request, streamObserver));
    sendGrpcRequest(request, future);
    return future;
  }

  private void sendGrpcRequest(
      final ConditionalServiceOuterClass.ConditionalEvaluateRequest request,
      final StreamObserver<ConditionalServiceOuterClass.ConditionalEvaluateResponse>
          streamObserver) {
    AuthorizationHeaders.attach(asyncStub, null, null, config)
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .evaluateConditional(request, streamObserver);
  }
}
