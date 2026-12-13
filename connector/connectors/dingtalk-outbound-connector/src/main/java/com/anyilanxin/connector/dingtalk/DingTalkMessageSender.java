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

import com.anyilanxin.connector.api.error.ConnectorExceptionBuilder;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.At;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.DingTalkAuthentication;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.Message;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** Sends a message through a DingTalk group chat robot webhook. */
public class DingTalkMessageSender {

  private static final ObjectMapper OBJECT_MAPPER =
      JsonMapper.builder().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

  private final HttpClient httpClient;

  public DingTalkMessageSender() {
    this(HttpClient.newHttpClient());
  }

  public DingTalkMessageSender(HttpClient httpClient) {
    this.httpClient = httpClient;
  }

  /**
   * Sends the message described by the input to the robot webhook and returns the DingTalk
   * response; a non-zero {@code errcode} is raised as a {@link
   * com.anyilanxin.connector.api.error.ConnectorException} with error code {@code
   * dingtalk:<errcode>}.
   */
  public DingTalkResponse send(DingTalkConnectorInput input) {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create(signedWebhook(input.authentication())))
            .header("Content-Type", "application/json;charset=utf-8")
            .POST(
                HttpRequest.BodyPublishers.ofString(
                    OBJECT_MAPPER.writeValueAsString(buildBody(input)), StandardCharsets.UTF_8))
            .build();
    final DingTalkResponse response;
    try {
      response =
          OBJECT_MAPPER.readValue(
              httpClient.send(request, BodyHandlers.ofString()).body(), DingTalkResponse.class);
    } catch (IOException | InterruptedException e) {
      throw new ConnectorExceptionBuilder()
          .errorCode("dingtalk:http")
          .message("Unable to reach the DingTalk webhook: " + e.getMessage())
          .cause(e)
          .build();
    }
    if (response.errcode() != 0) {
      throw new ConnectorExceptionBuilder()
          .errorCode("dingtalk:" + response.errcode())
          .message(response.errmsg())
          .build();
    }
    return response;
  }

  /** Appends the timestamp and sign query parameters when the robot uses sign-based security. */
  private String signedWebhook(DingTalkAuthentication authentication) {
    final String webhook = authentication.webhook();
    final String secret = authentication.secret();
    if (secret == null || secret.isBlank()) {
      return webhook;
    }
    final long timestamp = System.currentTimeMillis();
    return webhook + "&timestamp=" + timestamp + "&sign=" + DingTalkSigner.sign(timestamp, secret);
  }

  /**
   * Builds the webhook JSON body for the message type, including the at section when applicable.
   */
  private Map<String, Object> buildBody(DingTalkConnectorInput input) {
    final Message message = input.message();
    final Map<String, Object> body = new LinkedHashMap<>();
    if (message instanceof Message.Text text) {
      body.put("msgtype", Message.Text.TYPE);
      body.put("text", Map.of("content", text.content()));
      putAt(body, input.at());
    } else if (message instanceof Message.Markdown markdown) {
      body.put("msgtype", Message.Markdown.TYPE);
      body.put("markdown", Map.of("title", markdown.title(), "text", markdown.text()));
      putAt(body, input.at());
    } else if (message instanceof Message.Link link) {
      body.put("msgtype", Message.Link.TYPE);
      final Map<String, String> linkBody = new LinkedHashMap<>();
      linkBody.put("title", link.title());
      linkBody.put("text", link.text());
      linkBody.put("picUrl", link.picUrl());
      linkBody.put("messageUrl", link.messageUrl());
      body.put("link", linkBody);
    } else {
      throw new IllegalStateException("Unsupported message type: " + message.getClass().getName());
    }
    return body;
  }

  /** Adds the at section for text and markdown messages; link messages ignore it. */
  private void putAt(Map<String, Object> body, At at) {
    if (at == null) {
      return;
    }
    final Map<String, Object> atBody = new LinkedHashMap<>();
    putIfNotNull(atBody, "atMobiles", at.atMobiles());
    putIfNotNull(atBody, "atUserIds", at.atUserIds());
    putIfNotNull(atBody, "isAtAll", at.isAtAll());
    body.put("at", atBody);
  }

  private static void putIfNotNull(Map<String, Object> body, String key, Object value) {
    if (value != null) {
      body.put(key, value);
    }
  }
}
