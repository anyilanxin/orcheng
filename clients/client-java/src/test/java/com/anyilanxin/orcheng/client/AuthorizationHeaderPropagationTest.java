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

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.gateway.grpc.service.ExpressionServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceOuterClass;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for R2-P1-63: verifies central {@link AuthorizationHeaderInterceptor} and
 * command-level auth propagation across all gRPC commands with no duplicate headers.
 */
class AuthorizationHeaderPropagationTest {

  @Test
  void propagatesClientLevelAuthHeadersAcrossPreviouslyMissedCommandsWithoutDuplicates() {
    final AtomicInteger tokenCalls = new AtomicInteger();
    final AtomicInteger metadataCalls = new AtomicInteger();
    final OrchengClientBuilderImpl config = new OrchengClientBuilderImpl();
    config
        .usePlaintext()
        .authorizationTokenProvider(
            () -> {
              tokenCalls.incrementAndGet();
              return "client-token";
            })
        .authorizationMetadataProvider(
            () -> {
              metadataCalls.incrementAndGet();
              return Map.of("userId", "alice");
            });

    final CapturingChannel channel = new CapturingChannel();
    try (OrchengClient client = new OrchengClientImpl(config, channel)) {
      // 1. CreateProcessInstanceWithResult (provider fallback)
      client
          .newCreateProcessInstanceCommand()
          .processDefinitionKey("order-process")
          .latestVersion()
          .withResult()
          .send()
          .join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");

      // 2. GetSecret
      client.newGetSecretCommand("db-password").send().join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");

      // 3. DeployResource
      client
          .newDeployResourceCommand()
          .addResourceBytes("<definitions/>".getBytes(StandardCharsets.UTF_8), "test.bpmn")
          .send()
          .join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");

      // 4. EvaluateDecision
      client.newEvaluateDecisionCommand().decisionDefinitionKey("decision-1").send().join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");

      // 5. EvaluateExpression
      client.newEvaluateExpressionCommand().expression("=1 + 1").send().join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");

      // 6. TopologyCommand (uses raw stub without AuthorizationHeaders.attach -> interceptor covers it!)
      client.newTopologyCommand().send().join();
      assertSingleAuthHeaders(channel.lastHeaders(), "Bearer client-token", "alice");
    }

    // Exactly 1 provider invocation per RPC call (6 calls total, never double-invoked)
    assertThat(tokenCalls.get()).isEqualTo(6);
    assertThat(metadataCalls.get()).isEqualTo(6);
  }

  @Test
  void createProcessInstanceWithResultForwardsExplicitAuthOverrides() {
    final OrchengClientBuilderImpl config = new OrchengClientBuilderImpl();
    config
        .usePlaintext()
        .authorizationTokenProvider(() -> "default-token")
        .authorizationMetadataProvider(() -> Map.of("userId", "default-user"));

    final CapturingChannel channel = new CapturingChannel();
    try (OrchengClient client = new OrchengClientImpl(config, channel)) {
      client
          .newCreateProcessInstanceCommand()
          .processDefinitionKey("order-process")
          .latestVersion()
          .authorization("explicit-token")
          .authorizationMetadata(Map.of("userId", "bob", "groups", List.of("approvers")))
          .withResult()
          .fetchVariables("result")
          .send()
          .join();

      final Metadata headers = channel.lastHeaders();
      assertSingleAuthHeaders(headers, "Bearer explicit-token", "bob");
      assertThat(headers.get(AuthorizationHeaders.AUTHORIZATION_METADATA_HEADER))
          .contains("approvers");
    }
  }

  @Test
  void callOptionsOverridesTakePrecedenceInAuthorizationHeaderInterceptor() {
    final OrchengClientBuilderImpl config = new OrchengClientBuilderImpl();
    config
        .usePlaintext()
        .authorizationTokenProvider(() -> "provider-token")
        .authorizationMetadataProvider(() -> Map.of("userId", "provider-user"));

    final CapturingChannel channel = new CapturingChannel();
    final SecretServiceGrpc.SecretServiceStub stub =
        OrchengClientImpl.buildSecretService(channel, config)
            .withOption(AuthorizationHeaders.AUTHORIZATION_TOKEN_OPTION, "override-token")
            .withOption(
                AuthorizationHeaders.AUTHORIZATION_METADATA_OPTION,
                Map.of("userId", "override-user"));

    stub.getSecret(
        SecretServiceOuterClass.GetSecretRequest.newBuilder().setSecretName("k").build(),
        new io.grpc.stub.StreamObserver<>() {
          @Override
          public void onNext(final SecretServiceOuterClass.GetSecretResponse value) {}

          @Override
          public void onError(final Throwable t) {}

          @Override
          public void onCompleted() {}
        });

    assertSingleAuthHeaders(channel.lastHeaders(), "Bearer override-token", "override-user");
  }

  private static void assertSingleAuthHeaders(
      final Metadata headers, final String expectedAuth, final String expectedUserId) {
    final List<String> authValues = new ArrayList<>();
    final Iterable<String> rawAuth = headers.getAll(AuthorizationHeaders.AUTHORIZATION_HEADER);
    if (rawAuth != null) {
      rawAuth.forEach(authValues::add);
    }
    assertThat(authValues).containsExactly(expectedAuth);

    final List<String> metaValues = new ArrayList<>();
    final Iterable<String> rawMeta =
        headers.getAll(AuthorizationHeaders.AUTHORIZATION_METADATA_HEADER);
    if (rawMeta != null) {
      rawMeta.forEach(metaValues::add);
    }
    assertThat(metaValues).hasSize(1);
    assertThat(metaValues.getFirst()).contains("\"userId\":\"" + expectedUserId + "\"");
  }

  /** Lightweight in-memory ManagedChannel capturing outgoing gRPC headers for every RPC. */
  private static final class CapturingChannel extends ManagedChannel {
    private final List<Metadata> capturedHeaders = new ArrayList<>();
    private volatile boolean shutdown;

    Metadata lastHeaders() {
      assertThat(capturedHeaders).isNotEmpty();
      return capturedHeaders.getLast();
    }

    @Override
    public <RequestT, ResponseT> ClientCall<RequestT, ResponseT> newCall(
        final MethodDescriptor<RequestT, ResponseT> methodDescriptor,
        final CallOptions callOptions) {
      return new ClientCall<>() {
        private Listener<ResponseT> listener;

        @Override
        public void start(final Listener<ResponseT> responseListener, final Metadata headers) {
          this.listener = responseListener;
          final Metadata copy = new Metadata();
          copy.merge(headers);
          capturedHeaders.add(copy);
        }

        @Override
        public void request(final int numMessages) {}

        @Override
        public void cancel(final String message, final Throwable cause) {}

        @Override
        @SuppressWarnings("unchecked")
        public void halfClose() {
          ResponseT defaultResp =
              methodDescriptor.getResponseMarshaller().parse(new ByteArrayInputStream(new byte[0]));
          if (defaultResp instanceof ExpressionServiceOuterClass.EvaluateExpressionResponse) {
            defaultResp =
                (ResponseT)
                    ExpressionServiceOuterClass.EvaluateExpressionResponse.newBuilder()
                        .setResult("2")
                        .build();
          }
          listener.onHeaders(new Metadata());
          listener.onMessage(defaultResp);
          listener.onClose(Status.OK, new Metadata());
        }

        @Override
        public void sendMessage(final RequestT message) {}
      };
    }

    @Override
    public String authority() {
      return "in-memory-test";
    }

    @Override
    public ManagedChannel shutdown() {
      shutdown = true;
      return this;
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown;
    }

    @Override
    public ManagedChannel shutdownNow() {
      shutdown = true;
      return this;
    }

    @Override
    public boolean awaitTermination(final long timeout, final TimeUnit unit) {
      return true;
    }
  }
}
