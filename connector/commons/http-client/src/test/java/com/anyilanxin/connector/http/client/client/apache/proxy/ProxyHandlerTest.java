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

import static org.assertj.core.api.Assertions.assertThat;
import static uk.org.webcompere.systemstubs.SystemStubs.restoreSystemProperties;

import java.net.Authenticator;
import java.net.PasswordAuthentication;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.Credentials;
import org.apache.hc.client5.http.auth.CredentialsProvider;
import org.apache.hc.core5.http.protocol.BasicHttpContext;
import org.junit.jupiter.api.Test;

class ProxyHandlerTest {

  @Test
  void shouldResolveHttpSystemPropertyProxyCredentials() throws Exception {
    restoreSystemProperties(
        () -> {
          System.setProperty("http.proxyHost", "proxy.internal");
          System.setProperty("http.proxyPort", "3128");
          System.setProperty("http.proxyUser", "my-user");
          System.setProperty("http.proxyPassword", "demo");

          ProxyHandler handler = new ProxyHandler();
          CredentialsProvider provider =
              handler.getSystemPropertyCredentialsProvider("http").orElseThrow();

          Credentials matched =
              provider.getCredentials(
                  new AuthScope("proxy.internal", 3128), new BasicHttpContext());
          assertThat(matched).isNotNull();
          assertThat(matched.getUserPrincipal().getName()).isEqualTo("my-user");
          assertThat(matched.getPassword()).isEqualTo("demo".toCharArray());

          Credentials unmatched =
              provider.getCredentials(new AuthScope("other.host", 3128), new BasicHttpContext());
          assertThat(unmatched).isNull();
        });
  }

  @Test
  void shouldResolveHttpsSystemPropertyProxyCredentialsWhenPortOmitted() throws Exception {
    restoreSystemProperties(
        () -> {
          System.setProperty("https.proxyHost", "secure-proxy.internal");
          System.clearProperty("https.proxyPort");
          System.setProperty("https.proxyUser", "tls-user");
          System.setProperty("https.proxyPassword", "tls-pass");

          ProxyHandler handler = new ProxyHandler();
          CredentialsProvider provider =
              handler.getSystemPropertyCredentialsProvider("https").orElseThrow();

          Credentials matched =
              provider.getCredentials(
                  new AuthScope("secure-proxy.internal", 443), new BasicHttpContext());
          assertThat(matched).isNotNull();
          assertThat(matched.getUserPrincipal().getName()).isEqualTo("tls-user");
          assertThat(matched.getPassword()).isEqualTo("tls-pass".toCharArray());
        });
  }

  @Test
  void shouldReturnEmptyWhenSystemProxyUserOrHostMissing() throws Exception {
    restoreSystemProperties(
        () -> {
          System.setProperty("http.proxyHost", "proxy.internal");
          System.setProperty("http.proxyPort", "3128");
          System.setProperty("http.proxyUser", "");
          System.setProperty("http.proxyPassword", "demo");

          ProxyHandler handler = new ProxyHandler();
          assertThat(handler.getSystemPropertyCredentialsProvider("http")).isEmpty();
          assertThat(handler.getSystemPropertyCredentialsProvider("https")).isEmpty();
        });
  }

  @Test
  void shouldFallbackToSystemDefaultAuthenticatorForOtherScopes() throws Exception {
    restoreSystemProperties(
        () -> {
          System.setProperty("http.proxyHost", "proxy.internal");
          System.setProperty("http.proxyPort", "3128");
          System.setProperty("http.proxyUser", "proxy-user");
          System.setProperty("http.proxyPassword", "proxy-pass");

          Authenticator previous = Authenticator.getDefault();
          Authenticator.setDefault(
              new Authenticator() {
                @Override
                protected PasswordAuthentication getPasswordAuthentication() {
                  return new PasswordAuthentication("auth-user", "auth-pass".toCharArray());
                }
              });
          try {
            ProxyHandler handler = new ProxyHandler();
            CredentialsProvider provider =
                handler.getSystemPropertyCredentialsProvider("http").orElseThrow();

            Credentials fallback =
                provider.getCredentials(
                    new AuthScope("http", "127.0.0.1", 8080, "realm", "Basic"),
                    new BasicHttpContext());
            assertThat(fallback).isNotNull();
            assertThat(fallback.getUserPrincipal().getName()).isEqualTo("auth-user");
            assertThat(fallback.getPassword()).isEqualTo("auth-pass".toCharArray());
          } finally {
            Authenticator.setDefault(previous);
          }
        });
  }
}
