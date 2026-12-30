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
package com.anyilanxin.connector.dingtalk;

import com.anyilanxin.connector.api.error.ConnectorExceptionBuilder;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.At;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.DingTalkAuthentication;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.Message;
import com.anyilanxin.connector.http.client.blocklist.DefaultHttpBlocklistManager;
import com.anyilanxin.connector.http.client.blocklist.HttpBlockListManager;
import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidator;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidatorConfigHolder;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Sends a message through a DingTalk group chat robot webhook with SSRF, timeout, and body guards.
 */
public class DingTalkMessageSender {

  private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(20);
  private static final int MAX_RESPONSE_BYTES = 1024 * 1024;
  private static final int MAX_ERROR_SNIPPET_CHARS = 256;

  private static final ObjectMapper OBJECT_MAPPER =
      JsonMapper.builder().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

  private final HttpClient httpClient;
  private final HttpBlockListManager httpBlocklistManager;
  private final VerifiedHostValidator.Config hostValidatorConfigOverride;
  private final Duration requestTimeout;

  public DingTalkMessageSender() {
    this(
        HttpClient.newBuilder()
            .connectTimeout(DEFAULT_CONNECT_TIMEOUT)
            .followRedirects(HttpClient.Redirect.NEVER)
            .build(),
        new DefaultHttpBlocklistManager(),
        null,
        DEFAULT_REQUEST_TIMEOUT);
  }

  public DingTalkMessageSender(HttpClient httpClient) {
    this(httpClient, new DefaultHttpBlocklistManager(), null, DEFAULT_REQUEST_TIMEOUT);
  }

  public DingTalkMessageSender(
      HttpClient httpClient,
      HttpBlockListManager httpBlocklistManager,
      VerifiedHostValidator.Config hostValidatorConfig) {
    this(httpClient, httpBlocklistManager, hostValidatorConfig, DEFAULT_REQUEST_TIMEOUT);
  }

  public DingTalkMessageSender(
      HttpClient httpClient,
      HttpBlockListManager httpBlocklistManager,
      VerifiedHostValidator.Config hostValidatorConfig,
      Duration requestTimeout) {
    this.httpClient = httpClient;
    this.httpBlocklistManager =
        httpBlocklistManager != null ? httpBlocklistManager : new DefaultHttpBlocklistManager();
    this.hostValidatorConfigOverride = hostValidatorConfig;
    this.requestTimeout = requestTimeout != null ? requestTimeout : DEFAULT_REQUEST_TIMEOUT;
  }

  /**
   * Sends the message described by the input to the robot webhook and returns the DingTalk
   * response; a non-zero {@code errcode} is raised as a {@link
   * com.anyilanxin.connector.api.error.ConnectorException} with error code {@code
   * dingtalk:<errcode>}.
   */
  public DingTalkResponse send(DingTalkConnectorInput input) {
    final String targetUrl = signedWebhook(input.authentication());
    validateWebhookTarget(targetUrl);

    final HttpRequest request =
        HttpRequest.newBuilder(URI.create(targetUrl))
            .timeout(requestTimeout)
            .header("Content-Type", "application/json;charset=utf-8")
            .POST(
                HttpRequest.BodyPublishers.ofString(
                    OBJECT_MAPPER.writeValueAsString(buildBody(input)), StandardCharsets.UTF_8))
            .build();
    final DingTalkResponse response;
    try {
      final HttpResponse<InputStream> httpResponse =
          httpClient.send(request, BodyHandlers.ofInputStream());
      final int status = httpResponse.statusCode();
      final String bodyText;
      try (InputStream in = httpResponse.body()) {
        bodyText = readBounded(in);
      }
      if (status < 200 || status >= 300) {
        final String snippet =
            bodyText.length() > MAX_ERROR_SNIPPET_CHARS
                ? bodyText.substring(0, MAX_ERROR_SNIPPET_CHARS)
                : bodyText;
        throw new ConnectorExceptionBuilder()
            .errorCode("dingtalk:http")
            .message(
                "DingTalk webhook returned HTTP "
                    + status
                    + (snippet.isBlank() ? "" : ": " + snippet))
            .build();
      }
      response = OBJECT_MAPPER.readValue(bodyText, DingTalkResponse.class);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ConnectorExceptionBuilder()
          .errorCode("dingtalk:http")
          .message("Interrupted while reaching the DingTalk webhook: " + e.getMessage())
          .cause(e)
          .build();
    } catch (IOException e) {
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

  private void validateWebhookTarget(String targetUrl) {
    httpBlocklistManager.validateUrlAgainstBlocklist(targetUrl);
    final URI uri = URI.create(targetUrl);
    final String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
    if (!"http".equals(scheme) && !"https".equals(scheme)) {
      throw new ConnectorExceptionBuilder()
          .errorCode("dingtalk:http")
          .message("Unsupported DingTalk webhook scheme: " + scheme)
          .build();
    }
    final VerifiedHostValidator.Config config =
        hostValidatorConfigOverride != null
            ? hostValidatorConfigOverride
            : HostIpValidatorConfigHolder.get();
    if (config != null && config.enabled()) {
      final String host = uri.getHost();
      if (host == null || host.isBlank()) {
        throw new ConnectorExceptionBuilder()
            .errorCode("dingtalk:http")
            .message("DingTalk webhook host must not be blank")
            .build();
      }
      try {
        HostIpValidator.validate(
            host,
            config.allowRanges(),
            config.denyRanges(),
            config.unsafeAllowPrivateRanges(),
            config.allowLoopback());
      } catch (HostDeniedException e) {
        throw e;
      } catch (UnknownHostException e) {
        throw new ConnectorExceptionBuilder()
            .errorCode("dingtalk:http")
            .message("Could not resolve DingTalk webhook host: " + host)
            .cause(e)
            .build();
      }
    }
  }

  private static String readBounded(InputStream in) throws IOException {
    if (in == null) {
      return "";
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final byte[] buf = new byte[4096];
    int total = 0;
    int read;
    while ((read = in.read(buf)) != -1) {
      total += read;
      if (total > MAX_RESPONSE_BYTES) {
        throw new IOException(
            "DingTalk webhook response exceeded maximum size of " + MAX_RESPONSE_BYTES + " bytes");
      }
      out.write(buf, 0, read);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  /** Appends the timestamp and sign query parameters when the robot uses sign-based security. */
  private String signedWebhook(DingTalkAuthentication authentication) {
    final String webhook = authentication.webhook();
    final String secret = authentication.secret();
    if (secret == null || secret.isBlank()) {
      return webhook;
    }
    final long timestamp = System.currentTimeMillis();
    final String separator = webhook.contains("?") ? "&" : "?";
    return webhook
        + separator
        + "timestamp="
        + timestamp
        + "&sign="
        + DingTalkSigner.sign(timestamp, secret);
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
