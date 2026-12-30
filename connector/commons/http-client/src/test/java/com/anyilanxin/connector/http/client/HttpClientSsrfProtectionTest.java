/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.http.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.connector.api.error.ConnectorInputException;
import com.anyilanxin.connector.http.client.blocklist.DefaultHttpBlocklistManager;
import com.anyilanxin.connector.http.client.client.apache.CustomApacheHttpClient;
import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import com.anyilanxin.connector.http.client.mapper.StreamingHttpResponse;
import com.anyilanxin.connector.http.client.model.HttpClientRequest;
import com.anyilanxin.connector.http.client.model.HttpMethod;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP 客户端运行时 SSRF 防护与重定向每跳校验测试（ENG-P0-38）。
 */
class HttpClientSsrfProtectionTest {

  private HttpServer redirectServer;
  private HttpServer targetServer;

  @BeforeEach
  void setUp() throws Exception {
    targetServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    targetServer.createContext(
        "/secret",
        exchange -> {
          final byte[] body = "secret-data".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          try (var out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    targetServer.start();

    redirectServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    redirectServer.createContext(
        "/redir-to-secret",
        exchange -> {
          exchange
              .getResponseHeaders()
              .set("Location", "http://127.0.0.1:" + targetServer.getAddress().getPort() + "/secret");
          exchange.sendResponseHeaders(302, -1);
          exchange.close();
        });
    redirectServer.createContext(
        "/redir-to-meta",
        exchange -> {
          exchange
              .getResponseHeaders()
              .set("Location", "http://169.254.169.254/latest/meta-data/");
          exchange.sendResponseHeaders(302, -1);
          exchange.close();
        });
    redirectServer.start();
  }

  @AfterEach
  void tearDown() {
    redirectServer.stop(0);
    targetServer.stop(0);
  }

  @Test
  void hostValidatorBlocksLoopbackAndLinkLocalWhenEnabled() {
    final VerifiedHostValidator.Config strict =
        new VerifiedHostValidator.Config(true, List.of(), List.of(), false, false);
    final CustomApacheHttpClient client =
        new CustomApacheHttpClient(new DefaultHttpBlocklistManager(Map.of()), strict);

    final HttpClientRequest loopbackReq =
        request("http://127.0.0.1:" + targetServer.getAddress().getPort() + "/secret", true);
    assertThatThrownBy(() -> client.execute(loopbackReq, HttpClientSsrfProtectionTest::identity))
        .isInstanceOf(HostDeniedException.class);

    final HttpClientRequest metaReq =
        request("http://169.254.169.254/latest/meta-data/", true);
    assertThatThrownBy(() -> client.execute(metaReq, HttpClientSsrfProtectionTest::identity))
        .isInstanceOf(HostDeniedException.class);
  }

  @Test
  void orchengBlocklistPrefixBlocksFirstHopAndRedirectHop() {
    final var blocklist =
        new DefaultHttpBlocklistManager(
            Map.of("ORCHENG_CONNECTOR_HTTP_BLOCK_URL_META", "169.254.169.254"));
    final VerifiedHostValidator.Config disabled =
        new VerifiedHostValidator.Config(false, List.of(), List.of(), false, false);
    final CustomApacheHttpClient client = new CustomApacheHttpClient(blocklist, disabled);

    final HttpClientRequest directMeta =
        request("http://169.254.169.254/latest/meta-data/", false);
    assertThatThrownBy(() -> client.execute(directMeta, HttpClientSsrfProtectionTest::identity))
        .isInstanceOf(ConnectorInputException.class)
        .hasRootCauseMessage("The provided URL is not allowed (Block Name: META)");

    final HttpClientRequest redirectToMeta =
        request(
            "http://127.0.0.1:" + redirectServer.getAddress().getPort() + "/redir-to-meta", true);
    assertThatThrownBy(
            () -> client.execute(redirectToMeta, HttpClientSsrfProtectionTest::identity))
        .isInstanceOf(ConnectorInputException.class)
        .hasRootCauseMessage("The provided URL is not allowed (Block Name: META)");

    // 确认 blocklist 仍向后兼容旧前缀
    final var legacy =
        new DefaultHttpBlocklistManager(
            Map.of("CAMUNDA_CONNECTOR_HTTP_BLOCK_URL_LEGACY", "169.254.169.254"));
    assertThatThrownBy(
            () -> legacy.validateUrlAgainstBlocklist("http://169.254.169.254/latest/meta-data/"))
        .isInstanceOf(ConnectorInputException.class);
  }

  @Test
  void redirectHopIsValidatedAgainstHostBlocklistUsingOrchengTarget() {
    final var blocklist =
        new DefaultHttpBlocklistManager(
            Map.of(
                "ORCHENG_CONNECTOR_HTTP_BLOCK_URL_SECRET",
                "http://127.0.0.1:" + targetServer.getAddress().getPort() + "/secret"));
    final VerifiedHostValidator.Config disabled =
        new VerifiedHostValidator.Config(false, List.of(), List.of(), false, false);
    final CustomApacheHttpClient client = new CustomApacheHttpClient(blocklist, disabled);

    final HttpClientRequest redirReq =
        request(
            "http://127.0.0.1:" + redirectServer.getAddress().getPort() + "/redir-to-secret", true);
    assertThatThrownBy(() -> client.execute(redirReq, HttpClientSsrfProtectionTest::identity))
        .isInstanceOf(ConnectorInputException.class)
        .hasRootCauseMessage("The provided URL is not allowed (Block Name: SECRET)");
  }

  private static HttpClientRequest request(String url, boolean followRedirects) {
    final HttpClientRequest req = new HttpClientRequest();
    req.setMethod(HttpMethod.GET);
    req.setUrl(url);
    req.setFollowRedirects(followRedirects);
    req.setConnectionTimeoutInSeconds(3);
    req.setReadTimeoutInSeconds(3);
    return req;
  }

  private static String identity(StreamingHttpResponse response) {
    return String.valueOf(response.status());
  }
}
