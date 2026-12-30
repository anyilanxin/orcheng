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
package com.anyilanxin.orcheng.client.oauth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.client.command.CredentialsProvider;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 验证 OAuth 401 刷新代际计数：未过期吊销令牌必刷新，并发 401 仅刷新一次（ENG-P1-76）。 */
class OAuthCredentialsProviderRefreshTest {

  private static final CredentialsProvider.StatusCode UNAUTHORIZED =
      new CredentialsProvider.StatusCode() {
        @Override
        public int code() {
          return 16;
        }

        @Override
        public boolean isUnauthorized() {
          return true;
        }
      };

  @Test
  void refreshesValidRevokedTokenOn401AndCoalescesConcurrentRetries(@TempDir final Path tempDir)
      throws Exception {
    final AtomicInteger tokenCalls = new AtomicInteger();
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/oauth/token",
        exchange -> {
          final int seq = tokenCalls.incrementAndGet();
          if (seq >= 2) {
            try {
              Thread.sleep(80);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          final byte[] body =
              ("{\"access_token\":\"tok-"
                      + seq
                      + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}")
                  .getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();

    try {
      final int port = server.getAddress().getPort();
      final OAuthCredentialsProvider provider =
          new OAuthCredentialsProviderBuilder()
              .applyEnvironmentOverrides(false)
              .authorizationServerUrl("http://127.0.0.1:" + port + "/oauth/token")
              .clientId("cid")
              .clientSecret("csecret")
              .audience("aud")
              .credentialsCachePath(tempDir.resolve("credentials.yml").toString())
              .build();

      // 1. 首次拉取有效令牌 tok-1
      final Map<String, String> headers = new ConcurrentHashMap<>();
      provider.applyCredentials(headers::put);
      assertEquals("Bearer tok-1", headers.get("Authorization"));
      assertEquals(1, tokenCalls.get());

      // 2. 令牌本地未过期但服务端返回 401：并发 4 线程重试必须真实刷新且仅刷新 1 次
      final CountDownLatch ready = new CountDownLatch(4);
      final CountDownLatch start = new CountDownLatch(1);
      final List<Future<Boolean>> futures = new ArrayList<>();
      try (final ExecutorService pool = Executors.newFixedThreadPool(4)) {
        for (int i = 0; i < 4; i++) {
          futures.add(
              pool.submit(
                  () -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    return provider.shouldRetryRequest(UNAUTHORIZED);
                  }));
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        start.countDown();
        for (final Future<Boolean> f : futures) {
          assertTrue(f.get(5, TimeUnit.SECONDS));
        }
      }
      assertEquals(2, tokenCalls.get());

      headers.clear();
      provider.applyCredentials(headers::put);
      assertEquals("Bearer tok-2", headers.get("Authorization"));

      // 3. 再次串行 401：必须再次刷新（不因上一次 refreshEpoch 或本地未过期而跳过）
      assertTrue(provider.shouldRetryRequest(UNAUTHORIZED));
      assertEquals(3, tokenCalls.get());
    } finally {
      server.stop(0);
    }
  }
}
