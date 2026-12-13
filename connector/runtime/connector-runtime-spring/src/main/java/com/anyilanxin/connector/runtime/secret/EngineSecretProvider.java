/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.connector.runtime.secret;

import com.anyilanxin.connector.api.secret.SecretContext;
import com.anyilanxin.connector.api.secret.SecretProvider;
import com.anyilanxin.orcheng.client.OrchengClient;
import com.anyilanxin.orcheng.client.response.GetSecretResponse;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.time.Duration;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Engine-backed secret provider: resolves secrets from the orchestration engine's secret store
 * (deployed via {@code SecretService.DeploySecret}) through the client SDK. Reads are served by a
 * random partition on the engine side; the provider only adds a small TTL cache to keep the hot
 * path (connector variable replacement) off the network.
 *
 * <p>Resolution semantics on the provider chain: a missing or deleted secret returns {@code null}
 * so the next provider (e.g. the environment provider) is tried; engine errors (unreachable
 * cluster, timeouts) propagate — a silent fallback would mask the outage.
 *
 * <p>Only positive results are cached: a newly deployed secret is visible on the next lookup, while
 * a rotated value may serve stale for at most the TTL.
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class EngineSecretProvider implements SecretProvider {
  private static final Logger LOG = LoggerFactory.getLogger(EngineSecretProvider.class);

  /** Engine default tenant (unset tenant in the resolution context). */
  private static final String DEFAULT_TENANT_ID = "";

  private final OrchengClient client;
  private final Cache<String, String> cache;

  public EngineSecretProvider(final OrchengClient client, final Duration cacheTtl) {
    this.client = Objects.requireNonNull(client, "client must not be null");
    Objects.requireNonNull(cacheTtl, "cacheTtl must not be null");
    this.cache =
        cacheTtl.isZero() || cacheTtl.isNegative()
            ? null
            : Caffeine.newBuilder().expireAfterWrite(cacheTtl).build();
  }

  @Override
  public String getSecret(final String name, final SecretContext context) {
    final String tenantId =
        context == null || context.tenantId() == null ? DEFAULT_TENANT_ID : context.tenantId();
    if (cache != null) {
      final String cached = cache.getIfPresent(cacheKey(tenantId, name));
      if (cached != null) {
        return cached;
      }
    }
    LOG.debug("Fetching secret '{}' for tenant '{}' from the engine", name, tenantId);
    final GetSecretResponse response =
        client.newGetSecretCommand(name).tenantId(tenantId).send().join();
    if (!response.isFound()) {
      // Missing secrets are a normal state on the chain — next provider gets a chance
      return null;
    }
    final String value = response.getSecretValue();
    if (cache != null) {
      cache.put(cacheKey(tenantId, name), value);
    }
    return value;
  }

  /** Cache key: tenant and name are separated by a NUL so neither can forge the other's slot. */
  private static String cacheKey(final String tenantId, final String name) {
    return tenantId + '\0' + name;
  }
}
