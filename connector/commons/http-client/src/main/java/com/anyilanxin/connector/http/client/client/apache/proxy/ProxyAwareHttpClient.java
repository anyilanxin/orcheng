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

import com.anyilanxin.connector.http.client.blocklist.DefaultHttpBlocklistManager;
import com.anyilanxin.connector.http.client.blocklist.HttpBlockListManager;
import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidator;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidatorConfigHolder;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import javax.net.ssl.SSLContext;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.DefaultRedirectStrategy;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builder for creating a {@link CloseableHttpClient} with proxy support, DNS-level SSRF protection
 * via {@link HostIpValidator}, and per-hop redirect blocklist validation. This class is
 * thread-safe.
 */
public class ProxyAwareHttpClient implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(ProxyAwareHttpClient.class);

  private final ProxyHandler proxyHandler = new ProxyHandler();
  private final TimeoutConfiguration timeoutConfiguration;
  private final ProxyContext proxyContext;
  private final CloseableHttpClient client;
  private final boolean followRedirects;
  private final SSLContext sslContext;
  private final HttpBlockListManager httpBlocklistManager;
  private final VerifiedHostValidator.Config hostValidatorConfig;

  public record TimeoutConfiguration(int connectionTimeoutInSeconds, int readTimeoutInSeconds) {}

  public record ProxyContext(String scheme, String host) {}

  public ProxyAwareHttpClient(
      TimeoutConfiguration timeoutConfiguration,
      ProxyContext proxyContext,
      boolean followRedirects) {
    this(timeoutConfiguration, proxyContext, followRedirects, null);
  }

  public ProxyAwareHttpClient(
      TimeoutConfiguration timeoutConfiguration,
      ProxyContext proxyContext,
      boolean followRedirects,
      SSLContext sslContext) {
    this(
        timeoutConfiguration,
        proxyContext,
        followRedirects,
        sslContext,
        new DefaultHttpBlocklistManager(),
        HostIpValidatorConfigHolder.get());
  }

  public ProxyAwareHttpClient(
      TimeoutConfiguration timeoutConfiguration,
      ProxyContext proxyContext,
      boolean followRedirects,
      SSLContext sslContext,
      HttpBlockListManager httpBlocklistManager,
      VerifiedHostValidator.Config hostValidatorConfig) {
    this.timeoutConfiguration = timeoutConfiguration;
    this.proxyContext = proxyContext;
    this.followRedirects = followRedirects;
    this.sslContext = sslContext;
    this.httpBlocklistManager =
        httpBlocklistManager != null ? httpBlocklistManager : new DefaultHttpBlocklistManager();
    this.hostValidatorConfig =
        hostValidatorConfig != null ? hostValidatorConfig : HostIpValidatorConfigHolder.get();
    this.client = createClient();
  }

  @Override
  public void close() throws IOException {
    if (client != null) {
      client.close();
    }
  }

  public <T> T execute(ClassicHttpRequest request, HttpClientResponseHandler<T> responseHandler)
      throws IOException {
    return client.execute(request, responseHandler);
  }

  /**
   * Executes the request without closing the response. The caller MUST close the returned response
   * and this client to release the connection.
   */
  public ClassicHttpResponse executeOpen(ClassicHttpRequest request) throws IOException {
    return client.executeOpen(null, request, null);
  }

  private CloseableHttpClient createClient() {
    var builder = createHttpClientBuilder();

    setProxyIfConfigured(proxyContext, builder);

    builder
        .setDefaultRequestConfig(getRequestTimeoutConfig(timeoutConfiguration))
        .useSystemProperties();
    if (!followRedirects) {
      builder.disableRedirectHandling();
    } else {
      builder.setRedirectStrategy(
          new ValidatingRedirectStrategy(httpBlocklistManager, hostValidatorConfig));
    }
    return builder.build();
  }

  private void setProxyIfConfigured(ProxyContext proxyContext, HttpClientBuilder builder) {
    var envProxy = proxyHandler.getProxyDetails(proxyContext.scheme());
    if (envProxy.isPresent()) {
      var proxyDetails = envProxy.get();
      HttpHost proxyHttpHost =
          new HttpHost(proxyDetails.scheme(), proxyDetails.host(), proxyDetails.port());
      LOG.debug(
          "Using proxy for target scheme [{}] and host [{}] => [{}]",
          proxyContext.scheme(),
          proxyContext.host(),
          proxyHttpHost);
      builder.setDefaultCredentialsProvider(
          proxyHandler.getCredentialsProvider(proxyContext.scheme()));
      builder.setRoutePlanner(new ProxyRoutePlanner(proxyHttpHost));
      return;
    }

    proxyHandler
        .getSystemPropertyCredentialsProvider(proxyContext.scheme())
        .ifPresent(credentialsProvider -> {
          LOG.debug(
              "Using JVM system-property proxy credentials for target scheme [{}] and host [{}]",
              proxyContext.scheme(),
              proxyContext.host());
          builder.setDefaultCredentialsProvider(credentialsProvider);
        });
  }

  private HttpClientBuilder createHttpClientBuilder() {
    return HttpClients.custom().setConnectionManager(createConnectionManager());
  }

  private PoolingHttpClientConnectionManager createConnectionManager() {
    var builder =
        PoolingHttpClientConnectionManagerBuilder.create()
            .setMaxConnTotal(200)
            .setMaxConnPerRoute(50)
            .setDefaultConnectionConfig(
                ConnectionConfig.custom()
                    .setConnectTimeout(
                        Timeout.ofSeconds(timeoutConfiguration.connectionTimeoutInSeconds()))
                    .setSocketTimeout(
                        Timeout.ofSeconds(timeoutConfiguration.readTimeoutInSeconds()))
                    .build())
            .setDefaultSocketConfig(SocketConfig.custom().setSoKeepAlive(true).build());
    if (hostValidatorConfig != null && hostValidatorConfig.enabled()) {
      builder.setDnsResolver(validatingDnsResolver(hostValidatorConfig));
    }
    if (sslContext != null) {
      builder.setTlsSocketStrategy(new DefaultClientTlsStrategy(sslContext));
    }
    return builder.build();
  }

  private RequestConfig getRequestTimeoutConfig(TimeoutConfiguration timeoutConfiguration) {
    return RequestConfig.custom()
        .setConnectionRequestTimeout(
            Timeout.ofSeconds(timeoutConfiguration.connectionTimeoutInSeconds()))
        .setResponseTimeout(Timeout.ofSeconds(timeoutConfiguration.readTimeoutInSeconds()))
        .build();
  }

  private static DnsResolver validatingDnsResolver(VerifiedHostValidator.Config config) {
    return new DnsResolver() {
      @Override
      public InetAddress[] resolve(String host) throws UnknownHostException {
        if (host == null || host.isBlank()) {
          throw new UnknownHostException("host must not be null or blank");
        }
        final InetAddress[] resolved = InetAddress.getAllByName(host);
        if (resolved == null || resolved.length == 0) {
          throw new UnknownHostException("No IPs resolved for '" + host + "'");
        }
        for (InetAddress addr : resolved) {
          final HostIpValidator.Classification classification =
              HostIpValidator.classify(
                  addr,
                  config.allowRanges(),
                  config.denyRanges(),
                  config.unsafeAllowPrivateRanges(),
                  config.allowLoopback());
          if (!classification.isAllowed()) {
            throw new HostDeniedException(host, addr, classification);
          }
        }
        return resolved;
      }

      @Override
      public String resolveCanonicalHostname(String host) throws UnknownHostException {
        return resolve(host)[0].getCanonicalHostName();
      }
    };
  }

  private static final class ValidatingRedirectStrategy extends DefaultRedirectStrategy {
    private final HttpBlockListManager blockListManager;
    private final VerifiedHostValidator.Config hostValidatorConfig;

    private ValidatingRedirectStrategy(
        HttpBlockListManager blockListManager, VerifiedHostValidator.Config hostValidatorConfig) {
      this.blockListManager = blockListManager;
      this.hostValidatorConfig = hostValidatorConfig;
    }

    @Override
    public URI getLocationURI(HttpRequest request, HttpResponse response, HttpContext context)
        throws HttpException {
      final URI target = super.getLocationURI(request, response, context);
      blockListManager.validateUrlAgainstBlocklist(target.toString());
      if (hostValidatorConfig != null
          && hostValidatorConfig.enabled()
          && target.getHost() != null
          && !target.getHost().isBlank()) {
        try {
          HostIpValidator.validate(
              target.getHost(),
              hostValidatorConfig.allowRanges(),
              hostValidatorConfig.denyRanges(),
              hostValidatorConfig.unsafeAllowPrivateRanges(),
              hostValidatorConfig.allowLoopback());
        } catch (UnknownHostException e) {
          throw new HttpException("Could not resolve redirect host '" + target.getHost() + "'", e);
        }
      }
      return target;
    }
  }
}
