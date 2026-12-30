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
import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.RetriableClientFutureImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.ProcessInstanceServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ProcessInstanceServiceOuterClass;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * 手动清空指定已完结历史流程实例命令实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DeleteProcessInstanceHistoryCommandImpl
    implements DeleteProcessInstanceHistoryCommand {
  private final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub asyncStub;
  private final OrchengClientConfiguration config;
  private final Predicate<CredentialsProvider.StatusCode> retryPredicate;
  private final ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryRequest.Builder
      requestBuilder;
  private Duration requestTimeout;

  public DeleteProcessInstanceHistoryCommandImpl(
      final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub asyncStub,
      final OrchengClientConfiguration config,
      final Predicate<CredentialsProvider.StatusCode> retryPredicate) {
    this.asyncStub = asyncStub;
    this.config = config;
    this.retryPredicate = retryPredicate;
    requestBuilder =
        ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryRequest.newBuilder();
    requestTimeout(config.getDefaultRequestTimeout());
  }

  @Override
  public FinalCommandStep<DeleteProcessInstanceHistoryCommandResponse> requestTimeout(
      final Duration requestTimeout) {
    this.requestTimeout = requestTimeout;
    return this;
  }

  @Override
  public OrchengFuture<DeleteProcessInstanceHistoryCommandResponse> send() {
    final ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryRequest request =
        requestBuilder.build();
    final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub attached =
        AuthorizationHeaders.attach(asyncStub, null, null, config);

    final RetriableClientFutureImpl<
            DeleteProcessInstanceHistoryCommandResponse,
            ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryResponse>
        future =
            new RetriableClientFutureImpl<>(
                DeleteProcessInstanceHistoryCommandResponseImpl::new,
                retryPredicate,
                streamObserver -> sendGrpcRequest(attached, request, streamObserver));
    sendGrpcRequest(attached, request, future);
    return future;
  }

  private void sendGrpcRequest(
      final ProcessInstanceServiceGrpc.ProcessInstanceServiceStub attached,
      final ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryRequest request,
      final StreamObserver<ProcessInstanceServiceOuterClass.DeleteProcessInstanceHistoryResponse>
          streamObserver) {
    attached
        .withDeadlineAfter(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
        .deleteProcessInstanceHistory(request, streamObserver);
  }

  @Override
  public DeleteProcessInstanceHistoryCommand processInstanceId(final long processInstanceId) {
    requestBuilder.setProcessInstanceId(processInstanceId);
    return this;
  }
}
