/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.At;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.DingTalkAuthentication;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.Message;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Exercises the sender against a local HTTP server stub of the robot webhook. */
class DingTalkMessageSenderTest {

  private final JsonMapper jsonMapper = JsonMapper.builder().build();
  private final AtomicReference<String> lastMethod = new AtomicReference<>();
  private final AtomicReference<URI> lastUri = new AtomicReference<>();
  private final AtomicReference<String> lastContentType = new AtomicReference<>();
  private final AtomicReference<String> lastBody = new AtomicReference<>();
  private final AtomicReference<String> responseBody =
      new AtomicReference<>("{\"errcode\":0,\"errmsg\":\"ok\"}");

  private HttpServer server;
  private DingTalkMessageSender sender;

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext(
        "/robot/send",
        exchange -> {
          lastMethod.set(exchange.getRequestMethod());
          lastUri.set(exchange.getRequestURI());
          lastContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
          lastBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          final byte[] response =
              responseBody.get().getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json;charset=utf-8");
          exchange.sendResponseHeaders(200, response.length);
          try (var out = exchange.getResponseBody()) {
            out.write(response);
          }
        });
    server.start();
    sender = new DingTalkMessageSender(HttpClient.newHttpClient());
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  private String webhook() {
    return "http://localhost:" + server.getAddress().getPort() + "/robot/send?access_token=test";
  }

  @Test
  void sendsTextMessageWithAt() {
    final DingTalkResponse response =
        sender.send(
            new DingTalkConnectorInput(
                new DingTalkAuthentication(webhook(), null),
                new Message.Text("hello"),
                new At(List.of("13800138000"), null, true)));

    assertThat(response).isEqualTo(new DingTalkResponse(0, "ok"));
    assertThat(lastMethod.get()).isEqualTo("POST");
    assertThat(lastContentType.get()).isEqualTo("application/json;charset=utf-8");
    assertThat(lastUri.get().getQuery()).isEqualTo("access_token=test");
    final JsonNode body = jsonMapper.readTree(lastBody.get());
    assertThat(body.get("msgtype").asString()).isEqualTo("text");
    assertThat(body.get("text").get("content").asString()).isEqualTo("hello");
    assertThat(body.get("at").get("atMobiles").get(0).asString()).isEqualTo("13800138000");
    assertThat(body.get("at").get("isAtAll").asBoolean()).isTrue();
    assertThat(body.get("at").has("atUserIds")).isFalse();
  }

  @Test
  void sendsMarkdownMessage() {
    sender.send(
        new DingTalkConnectorInput(
            new DingTalkAuthentication(webhook(), null),
            new Message.Markdown("deploy", "# deployed"),
            null));

    final JsonNode body = jsonMapper.readTree(lastBody.get());
    assertThat(body.get("msgtype").asString()).isEqualTo("markdown");
    assertThat(body.get("markdown").get("title").asString()).isEqualTo("deploy");
    assertThat(body.get("markdown").get("text").asString()).isEqualTo("# deployed");
    assertThat(body.get("markdown").size()).isEqualTo(2);
  }

  @Test
  void sendsLinkMessageWithoutAt() {
    sender.send(
        new DingTalkConnectorInput(
            new DingTalkAuthentication(webhook(), null),
            new Message.Link("release", "published", "https://example.com/p.png",
                "https://example.com/release"),
            new At(List.of("13800138000"), null, null)));

    final JsonNode body = jsonMapper.readTree(lastBody.get());
    assertThat(body.get("msgtype").asString()).isEqualTo("link");
    assertThat(body.get("link").get("title").asString()).isEqualTo("release");
    assertThat(body.get("link").get("text").asString()).isEqualTo("published");
    assertThat(body.get("link").get("picUrl").asString()).isEqualTo("https://example.com/p.png");
    assertThat(body.get("link").get("messageUrl").asString())
        .isEqualTo("https://example.com/release");
    assertThat(body.has("at")).isFalse();
  }

  @Test
  void appendsTimestampAndSignWhenSecretPresent() {
    sender.send(
        new DingTalkConnectorInput(
            new DingTalkAuthentication(webhook(), "SECTEST123"),
            new Message.Text("signed"),
            null));

    // raw query keeps the percent-encoding of the sign value
    final String query = lastUri.get().getRawQuery();
    assertThat(query).contains("access_token=test");
    assertThat(query).containsPattern("timestamp=\\d+");
    // the sign must be the URL-encoded signature of the timestamp sent alongside it
    final long timestamp = Long.parseLong(query.replaceAll(".*timestamp=(\\d+).*", "$1"));
    final String sign = query.replaceAll(".*sign=([^&]*).*", "$1");
    assertThat(sign).isEqualTo(DingTalkSigner.sign(timestamp, "SECTEST123"));
  }

  @Test
  void raisesConnectorExceptionOnNonZeroErrcode() {
    responseBody.set("{\"errcode\":310000,\"errmsg\":\"keywords not in content\"}");

    assertThatThrownBy(
            () ->
                sender.send(
                    new DingTalkConnectorInput(
                        new DingTalkAuthentication(webhook(), null),
                        new Message.Text("hello"),
                        null)))
        .isInstanceOf(ConnectorException.class)
        .hasMessage("keywords not in content")
        .extracting("errorCode")
        .isEqualTo("dingtalk:310000");
  }
}
