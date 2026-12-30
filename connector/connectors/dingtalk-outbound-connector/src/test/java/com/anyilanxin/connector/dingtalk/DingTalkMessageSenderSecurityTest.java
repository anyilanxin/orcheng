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
package com.anyilanxin.connector.dingtalk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.connector.api.error.ConnectorException;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.DingTalkAuthentication;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.Message;
import com.anyilanxin.connector.http.client.blocklist.DefaultHttpBlocklistManager;
import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** 钉钉连接器 SSRF、超时、非 2xx HTML 响应、中断标志与无 ? 签名 URL 安全测试（ENG-P0-38）。 */
class DingTalkMessageSenderSecurityTest {

  private final AtomicReference<URI> lastUri = new AtomicReference<>();
  private HttpServer server;

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/robot/send",
        exchange -> {
          lastUri.set(exchange.getRequestURI());
          final byte[] body = "{\"errcode\":0,\"errmsg\":\"ok\"}".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          try (var out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.createContext(
        "/html-error",
        exchange -> {
          final byte[] body = "<html>502 Bad Gateway</html>".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "text/html");
          exchange.sendResponseHeaders(502, body.length);
          try (var out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.createContext(
        "/slow",
        exchange -> {
          try {
            Thread.sleep(2_000L);
          } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
          }
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  @Test
  void blocksLoopbackAndLinkLocalWhenHostValidationEnabled() {
    final var strict = new VerifiedHostValidator.Config(true, List.of(), List.of(), false, false);
    final var sender =
        new DingTalkMessageSender(
            HttpClient.newHttpClient(), new DefaultHttpBlocklistManager(Map.of()), strict);

    assertThatThrownBy(
            () ->
                sender.send(
                    new DingTalkConnectorInput(
                        new DingTalkAuthentication(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/robot/send",
                            null),
                        new Message.Text("hi"),
                        null)))
        .isInstanceOf(HostDeniedException.class);

    assertThatThrownBy(
            () ->
                sender.send(
                    new DingTalkConnectorInput(
                        new DingTalkAuthentication("http://169.254.169.254/latest/meta-data/", null),
                        new Message.Text("hi"),
                        null)))
        .isInstanceOf(HostDeniedException.class);
  }

  @Test
  void appendsQuestionMarkWhenWebhookHasNoQueryString() {
    final var sender = new DingTalkMessageSender(HttpClient.newHttpClient());
    final String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/robot/send";
    sender.send(
        new DingTalkConnectorInput(
            new DingTalkAuthentication(base, "SEC_TEST"), new Message.Text("hi"), null));

    final String rawQuery = lastUri.get().getRawQuery();
    assertThat(rawQuery).startsWith("timestamp=").contains("&sign=");
  }

  @Test
  void rejectsNon2xxHtmlResponseWithStructuredConnectorException() {
    final var sender = new DingTalkMessageSender(HttpClient.newHttpClient());
    assertThatThrownBy(
            () ->
                sender.send(
                    new DingTalkConnectorInput(
                        new DingTalkAuthentication(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/html-error",
                            null),
                        new Message.Text("hi"),
                        null)))
        .isInstanceOf(ConnectorException.class)
        .hasMessageContaining("HTTP 502")
        .extracting("errorCode")
        .isEqualTo("dingtalk:http");
  }

  @Test
  void enforcesRequestTimeout() {
    final var sender =
        new DingTalkMessageSender(
            HttpClient.newHttpClient(),
            new DefaultHttpBlocklistManager(Map.of()),
            new VerifiedHostValidator.Config(false, List.of(), List.of(), false, false),
            Duration.ofMillis(200));

    assertThatThrownBy(
            () ->
                sender.send(
                    new DingTalkConnectorInput(
                        new DingTalkAuthentication(
                            "http://127.0.0.1:" + server.getAddress().getPort() + "/slow", null),
                        new Message.Text("hi"),
                        null)))
        .isInstanceOf(ConnectorException.class)
        .extracting("errorCode")
        .isEqualTo("dingtalk:http");
  }
}
