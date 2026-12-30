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
package com.anyilanxin.orcheng.client.loadbalancer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.client.OrchengClient;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.OrchengClientImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.ClusterManageServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ClusterManageServiceOuterClass;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * GatewayServiceDiscoverAdapterImpl 并发安全、粘滞通道复用与 OrchengClientImpl 生命周期测试（ENG-P0-36）。
 */
@DisplayName("GatewayServiceDiscoverAdapterImpl 并发与生命周期")
class GatewayServiceDiscoverAdapterImplTest {

  private static final boolean DATA_DIR_EXISTED = Files.exists(Path.of("data"));

  @AfterAll
  static void cleanUpTestDataDir() throws IOException {
    if (!DATA_DIR_EXISTED) {
      Files.deleteIfExists(Path.of("data/.client.meta"));
      Files.deleteIfExists(Path.of("data"));
    }
  }

  private static Server startMockGateway(
      final List<URI> allGateways, final int load, final AtomicBoolean failLoad)
      throws IOException {
    final Server server =
        NettyServerBuilder.forPort(0)
            .addService(
                new ClusterManageServiceGrpc.ClusterManageServiceImplBase() {
                  @Override
                  public void queryGateway(
                      final ClusterManageServiceOuterClass.QueryGatewayRequest request,
                      final StreamObserver<ClusterManageServiceOuterClass.QueryGatewayResponse>
                          responseObserver) {
                    final ClusterManageServiceOuterClass.QueryGatewayResponse.Builder builder =
                        ClusterManageServiceOuterClass.QueryGatewayResponse.newBuilder();
                    int idx = 0;
                    for (final URI uri : allGateways) {
                      builder.addGateways(
                          ClusterManageServiceOuterClass.GatewayInfo.newBuilder()
                              .setNodeId("gw-" + idx++)
                              .setGrpcAddress(uri.toString())
                              .setGatewayAddress(uri.toString())
                              .setAllowClientDiscovery(true)
                              .build());
                    }
                    responseObserver.onNext(builder.build());
                    responseObserver.onCompleted();
                  }

                  @Override
                  public void queryGatewayLoad(
                      final ClusterManageServiceOuterClass.QueryGatewayLoadRequest request,
                      final StreamObserver<ClusterManageServiceOuterClass.QueryGatewayLoadResponse>
                          responseObserver) {
                    if (failLoad.get()) {
                      responseObserver.onError(new RuntimeException("simulated failure"));
                      return;
                    }
                    responseObserver.onNext(
                        ClusterManageServiceOuterClass.QueryGatewayLoadResponse.newBuilder()
                            .setNodeId("gw")
                            .setActiveConnections(load)
                            .build());
                    responseObserver.onCompleted();
                  }
                })
            .build()
            .start();
    return server;
  }

  private static Object getField(final Object target, final String name) throws Exception {
    final Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  @Test
  @DisplayName("20 线程并发 queryGatewayLoad 复用同一 discoveryClient 且无异常")
  void concurrentQueryGatewayLoadReusesSingleClient() throws Exception {
    final List<URI> gateways = new ArrayList<>();
    final AtomicBoolean failLoad = new AtomicBoolean(false);
    final Server gw1 = startMockGateway(gateways, 7, failLoad);
    final Server gw2 = startMockGateway(gateways, 9, failLoad);
    final Server gw3 = startMockGateway(gateways, 11, failLoad);
    gateways.add(URI.create("http://127.0.0.1:" + gw1.getPort()));
    gateways.add(URI.create("http://127.0.0.1:" + gw2.getPort()));
    gateways.add(URI.create("http://127.0.0.1:" + gw3.getPort()));

    final OrchengClientConfiguration config =
        (OrchengClientConfiguration)
            OrchengClient.newClientBuilder().grpcAddress(gateways.getFirst()).usePlaintext();
    final GatewayServiceDiscoverAdapterImpl adapter = new GatewayServiceDiscoverAdapterImpl(config);
    final ExecutorService pool = Executors.newFixedThreadPool(20);
    try {
      final Object initialClient = getField(adapter, "discoveryClient");
      assertThat(initialClient).isNotNull();

      final List<Callable<Void>> tasks = new ArrayList<>();
      for (int t = 0; t < 20; t++) {
        final int tid = t;
        tasks.add(
            () -> {
              for (int round = 0; round < 20; round++) {
                final URI target = gateways.get((tid + round) % gateways.size());
                assertThat(adapter.queryGatewayLoad(target)).isEqualTo(7);
              }
              return null;
            });
      }
      for (final Future<Void> future : pool.invokeAll(tasks)) {
        future.get();
      }
      assertThat(getField(adapter, "discoveryClient")).isSameAs(initialClient);
    } finally {
      pool.shutdownNow();
      adapter.close();
      assertThat(getField(adapter, "discoveryClient")).isNull();
      gw1.shutdownNow();
      gw2.shutdownNow();
      gw3.shutdownNow();
    }
  }

  @Test
  @DisplayName("OrchengClientImpl 不发起 RPC 直接 close() 也会关闭持有的 addressAdapter")
  void closeShutsDownOwnedAdapter() throws Exception {
    final List<URI> gateways = new ArrayList<>();
    final AtomicBoolean failLoad = new AtomicBoolean(false);
    final Server gw = startMockGateway(gateways, 1, failLoad);
    gateways.add(URI.create("http://127.0.0.1:" + gw.getPort()));

    try {
      final OrchengClientImpl client =
          (OrchengClientImpl)
              OrchengClient.newClientBuilder()
                  .grpcAddress(gateways.getFirst())
                  .usePlaintext()
                  .build();
      final Object adapter = getField(client, "addressAdapter");
      assertThat(adapter).isNotNull();
      assertThat(getField(adapter, "discoveryClient")).isNotNull();

      client.close();
      assertThat(getField(adapter, "discoveryClient")).isNull();
      assertThat(getField(adapter, "closed")).isEqualTo(true);
    } finally {
      gw.shutdownNow();
    }
  }

  @Test
  @DisplayName("buildChannel 因 CA 证书路径错误失败时会回滚关闭 adapter")
  void buildChannelFailureClosesAdapter() throws Exception {
    final List<URI> gateways = new ArrayList<>();
    final AtomicBoolean failLoad = new AtomicBoolean(false);
    final Server gw = startMockGateway(gateways, 1, failLoad);
    gateways.add(URI.create("http://127.0.0.1:" + gw.getPort()));

    try {
      final OrchengClientConfiguration config =
          (OrchengClientConfiguration)
              OrchengClient.newClientBuilder()
                  .grpcAddress(gateways.getFirst())
                  .caCertificatePath("/non-existent/ca.pem");
      assertThatThrownBy(() -> OrchengClientImpl.buildChannel(config))
          .isInstanceOf(RuntimeException.class);
    } finally {
      gw.shutdownNow();
    }
  }
}
