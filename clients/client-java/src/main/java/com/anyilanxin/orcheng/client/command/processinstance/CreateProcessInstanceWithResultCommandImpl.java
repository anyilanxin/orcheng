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
package com.anyilanxin.orcheng.client.command.processinstance;

import com.anyilanxin.orcheng.client.AuthorizationHeaders;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.*;
import com.anyilanxin.orcheng.gateway.grpc.service.ProcessInstanceServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ProcessInstanceServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public class CreateProcessInstanceWithResultCommandImpl
    implements CreateProcessInstanceCommand.CreateProcessInstanceWithResultCommandStep1 {

  private static final Duration DEADLINE_OFFSET = Duration.ofSeconds(10);
  private final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final JsonMapper jsonMapper;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private final ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultRequest.Builder
      requestBuilder;
  private Duration requestTimeout;
  private final Set<String> defaultTenantIds;
  private final Set<String> customTenantIds;
  private final String authorizationToken;
  private final Map<String, Object> authorizationMetadata;

  public CreateProcessInstanceWithResultCommandImpl(
      final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub asyncStub,
      final OrchengClientConfiguration config,
      final JsonMapper jsonMapper,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final ProcessInstanceServiceOuterClass.CreateProcessInstanceRequest createRequest) {
    this(asyncStub, config, jsonMapper, retryPredicate, createRequest, null, null);
  }

  public CreateProcessInstanceWithResultCommandImpl(
      final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub asyncStub,
      final OrchengClientConfiguration config,
      final JsonMapper jsonMapper,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate,
      final ProcessInstanceServiceOuterClass.CreateProcessInstanceRequest createRequest,
      final String authorizationToken,
      final Map<String, Object> authorizationMetadata) {
    this.asyncStub = asyncStub;
    this.config = config;
    this.jsonMapper = jsonMapper;
    this.retryPredicate = retryPredicate;
    this.authorizationToken = authorizationToken;
    this.authorizationMetadata = authorizationMetadata;

    requestBuilder =
        ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultRequest.newBuilder()
            .setRequest(createRequest);
    if (createRequest.getTenantId().isBlank()) {
      tenantId(CommandWithTenantStep.normalizeTenantId(config.getDefaultTenantId()));
    }
    requestTimeout(config.getDefaultRequestTimeout());
    defaultTenantIds = new HashSet<>(config.getDefaultJobWorkerTenantIds());
    customTenantIds = new HashSet<>();
  }

  @Override
  public CreateProcessInstanceCommand.CreateProcessInstanceWithResultCommandStep1 fetchVariables(
      final List<String> fetchVariables) {
    requestBuilder.addAllFetchVariables(fetchVariables);
    return this;
  }

  @Override
  public CreateProcessInstanceCommand.CreateProcessInstanceWithResultCommandStep1 fetchVariables(
      final String... fetchVariables) {
    requestBuilder.addAllFetchVariables(List.of(fetchVariables));
    return this;
  }

  @Override
  public CreateProcessInstanceCommand.CreateProcessInstanceWithResultCommandStep1 tenantId(
      final String tenantId) {
    requestBuilder.setRequest(requestBuilder.getRequestBuilder().setTenantId(tenantId).build());
    return this;
  }

  @Override
  public FinalCommandStep<CreateProcessInstanceWithResultCommandResponse> requestTimeout(
      final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<CreateProcessInstanceWithResultCommandResponse> send() {
    return sendGrpcRequest();
  }

  private OrchengFuture<CreateProcessInstanceWithResultCommandResponse> sendGrpcRequest() {
    final ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultRequest request =
        requestBuilder.build();
    // 授权头在请求线程一次性物化到 stub：重试跑在 gRPC 回调线程，宿主 ThreadLocal 身份不可见
    final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, authorizationToken, authorizationMetadata, config);
    final RetriableClientFutureImpl<
            CreateProcessInstanceWithResultCommandResponse,
            ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultResponse>
        future =
            new RetriableClientFutureImpl<>(
                CreateProcessInstanceWithResultCommandResponseImpl::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));

    sendGrpcRequest(attached, request, future);

    return future;
  }

  private void sendGrpcRequest(
      final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub attached,
      final ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultRequest request,
      final StreamObserver<ProcessInstanceServiceOuterClass.CreateProcessInstanceWithResultResponse>
          streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .createProcessInstanceWithResult(request, streamObserver);
  }
}
