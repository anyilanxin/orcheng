/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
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
package com.anyilanxin.connector.http.client.client.apache.proxy;

import static com.anyilanxin.connector.http.client.proxy.ProxyConfiguration.SCHEME_HTTP;
import static com.anyilanxin.connector.http.client.proxy.ProxyConfiguration.SCHEME_HTTPS;

import com.anyilanxin.connector.http.client.proxy.EnvironmentProxyConfiguration;
import com.anyilanxin.connector.http.client.proxy.ProxyConfiguration;
import com.anyilanxin.connector.http.client.proxy.ProxyConfiguration.ProxyDetails;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.Credentials;
import org.apache.hc.client5.http.auth.CredentialsProvider;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.auth.SystemDefaultCredentialsProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class is responsible for handling proxy configuration for the Apache HTTP client. It
 * delegates environment variable reading to {@link EnvironmentProxyConfiguration} and provides
 * Apache-specific credentials providers, including JVM system-property proxy authentication support
 * for httpclient5 5.7+.
 *
 * @see EnvironmentProxyConfiguration for the list of supported environment variables
 */
public class ProxyHandler {
  private static final Logger LOG = LoggerFactory.getLogger(ProxyHandler.class);
  private static final int ANY_PORT = -1;

  private final ProxyConfiguration proxyConfiguration;
  private final Map<String, CredentialsProvider> credentialsProvidersForProtocols;

  public ProxyHandler() {
    this.proxyConfiguration = EnvironmentProxyConfiguration.withDefaults();
    this.credentialsProvidersForProtocols = initializeCredentialsProviders();
  }

  public Optional<ProxyDetails> getProxyDetails(String protocol) {
    return proxyConfiguration.getProxyDetails(protocol);
  }

  private Map<String, CredentialsProvider> initializeCredentialsProviders() {
    Map<String, CredentialsProvider> providers = new HashMap<>();
    for (String protocol : List.of(SCHEME_HTTP, SCHEME_HTTPS)) {
      proxyConfiguration
          .getProxyDetails(protocol)
          .filter(ProxyDetails::hasCredentials)
          .ifPresent(p -> {
            BasicCredentialsProvider provider = new BasicCredentialsProvider();
            provider.setCredentials(
                new AuthScope(p.host(), p.port()),
                new UsernamePasswordCredentials(p.user(), p.password().toCharArray()));
            providers.put(protocol, provider);
          });
    }
    return providers;
  }

  public CredentialsProvider getCredentialsProvider(String protocol) {
    return credentialsProvidersForProtocols.getOrDefault(protocol, new BasicCredentialsProvider());
  }

  /**
   * Builds a {@link CredentialsProvider} from JVM proxy system properties ({@code http.proxy*} /
   * {@code https.proxy*}) for the target protocol when environment-variable proxy configuration is
   * not active. Falls back to {@link SystemDefaultCredentialsProvider} so {@link
   * java.net.Authenticator} continues to work for non-matching scopes.
   */
  public Optional<CredentialsProvider> getSystemPropertyCredentialsProvider(String protocol) {
    String normalized = normalizeProtocol(protocol);
    if (!SCHEME_HTTP.equals(normalized) && !SCHEME_HTTPS.equals(normalized)) {
      return Optional.empty();
    }

    String proxyHost = System.getProperty(normalized + ".proxyHost");
    String proxyUser = System.getProperty(normalized + ".proxyUser");
    if (StringUtils.isBlank(proxyHost) || StringUtils.isBlank(proxyUser)) {
      return Optional.empty();
    }

    String proxyPortProp = System.getProperty(normalized + ".proxyPort");
    String proxyPassword = System.getProperty(normalized + ".proxyPassword");
    int proxyPort = parseSystemProxyPort(normalized, proxyPortProp);
    char[] passwordChars = proxyPassword != null ? proxyPassword.toCharArray() : new char[0];

    BasicCredentialsProvider configuredProvider = new BasicCredentialsProvider();
    configuredProvider.setCredentials(
        new AuthScope(proxyHost.trim(), proxyPort),
        new UsernamePasswordCredentials(proxyUser, passwordChars));
    SystemDefaultCredentialsProvider fallbackProvider = new SystemDefaultCredentialsProvider();

    return Optional.of((authScope, context) -> {
      Credentials credentials = configuredProvider.getCredentials(authScope, context);
      return credentials != null
          ? credentials
          : fallbackProvider.getCredentials(authScope, context);
    });
  }

  private static String normalizeProtocol(String protocol) {
    if (protocol == null) {
      return null;
    }
    int slash = protocol.indexOf('/');
    String base = slash > 0 ? protocol.substring(0, slash) : protocol;
    return base.trim().toLowerCase(Locale.ROOT);
  }

  private static int parseSystemProxyPort(String protocol, String portValue) {
    if (StringUtils.isBlank(portValue)) {
      return ANY_PORT;
    }
    try {
      int port = Integer.parseInt(portValue.trim());
      if (port >= 1 && port <= 65535) {
        return port;
      }
      LOG.debug(
          "Ignoring out-of-range system property {}.proxyPort='{}'; matching any port for host",
          protocol,
          portValue);
      return ANY_PORT;
    } catch (NumberFormatException e) {
      LOG.debug(
          "Ignoring invalid system property {}.proxyPort='{}'; matching any port for host",
          protocol,
          portValue);
      return ANY_PORT;
    }
  }
}
