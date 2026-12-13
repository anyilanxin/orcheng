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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.connector.api.secret.SecretContext;
import com.anyilanxin.orcheng.client.OrchengClient;
import com.anyilanxin.orcheng.client.command.OrchengFuture;
import com.anyilanxin.orcheng.client.command.secret.GetSecretCommand;
import com.anyilanxin.orcheng.client.response.GetSecretResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 引擎密钥 provider 单元测试：命中回值、未命中回 null 走 provider 链下一环、租户随上下文透传（无上下文回引擎默认租户）、TTL 缓存命中期内不打网络、负结果不缓存（新部署立即可见）、引擎错误直接抛出不静默兜底。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class EngineSecretProviderTest {

  private static final String LIVE_SECRET = "db-password";
  private static final String MISSING_SECRET = "not-deployed";

  private final OrchengClient client = mock(OrchengClient.class);
  private final SecretContext acmeContext = new SecretContext("ACME", "proc-1", "engine-1");

  @Test
  void resolvesValueAndPassesTenantFromContext() {
    final GetSecretCommand command = commandReturning(true, "s3cret");
    final List<String> requestedTenants = new ArrayList<>();
    when(command.tenantId(anyString()))
        .thenAnswer(
            invocation -> {
              requestedTenants.add(invocation.getArgument(0));
              return command;
            });
    when(client.newGetSecretCommand(anyString())).thenReturn(command);
    final var provider = new EngineSecretProvider(client, Duration.ZERO);

    assertEquals("s3cret", provider.getSecret(LIVE_SECRET, acmeContext));
    assertEquals("s3cret", provider.getSecret(LIVE_SECRET, acmeContext));

    // 租户随上下文透传；无上下文回引擎默认租户（空串），不抛 NPE
    assertEquals(List.of("ACME", "ACME"), requestedTenants);
    assertEquals("s3cret", provider.getSecret(LIVE_SECRET));
    assertEquals(List.of("ACME", "ACME", ""), requestedTenants);
  }

  @Test
  void missingSecretReturnsNullForNextProviderOnChain() {
    final GetSecretCommand missing = commandReturning(false, "");
    when(client.newGetSecretCommand(anyString())).thenReturn(missing);
    final var provider = new EngineSecretProvider(client, Duration.ZERO);

    assertNull(provider.getSecret(MISSING_SECRET, acmeContext));
  }

  @Test
  void cachesPositiveResultsForTheTtlAndLeavesMissesUncached() {
    final GetSecretCommand live = commandReturning(true, "s3cret");
    final GetSecretCommand missing = commandReturning(false, "");
    when(client.newGetSecretCommand(LIVE_SECRET)).thenReturn(live);
    when(client.newGetSecretCommand(MISSING_SECRET)).thenReturn(missing);
    final var provider = new EngineSecretProvider(client, Duration.ofSeconds(60));

    // 缓存命中期内同租户同名不再打网络
    assertEquals("s3cret", provider.getSecret(LIVE_SECRET, acmeContext));
    assertEquals("s3cret", provider.getSecret(LIVE_SECRET, acmeContext));
    verify(client, times(1)).newGetSecretCommand(LIVE_SECRET);

    // 负结果不缓存：未命中每次都打网络（新部署的密钥立即可见）
    assertNull(provider.getSecret(MISSING_SECRET, acmeContext));
    assertNull(provider.getSecret(MISSING_SECRET, acmeContext));
    verify(client, times(2)).newGetSecretCommand(MISSING_SECRET);
  }

  @Test
  @SuppressWarnings("unchecked")
  void engineErrorsPropagateInsteadOfSilentFallback() {
    final GetSecretCommand failing = mock(GetSecretCommand.class);
    when(failing.tenantId(anyString())).thenReturn(failing);
    when(failing.send()).thenThrow(new IllegalStateException("engine unreachable"));
    when(client.newGetSecretCommand(anyString())).thenReturn(failing);

    final var provider = new EngineSecretProvider(client, Duration.ofSeconds(60));
    assertThrows(IllegalStateException.class, () -> provider.getSecret(LIVE_SECRET, acmeContext));
  }

  /** 顶层预构建命令链（不在 answer 内嵌 stubbing）：send() 恒回固定结果 */
  @SuppressWarnings("unchecked")
  private GetSecretCommand commandReturning(final boolean found, final String value) {
    final GetSecretCommand command = mock(GetSecretCommand.class);
    when(command.tenantId(anyString())).thenReturn(command);
    final GetSecretResponse response = mock(GetSecretResponse.class);
    when(response.isFound()).thenReturn(found);
    when(response.getSecretValue()).thenReturn(value);
    final OrchengFuture<GetSecretResponse> future = mock(OrchengFuture.class);
    when(future.join()).thenReturn(response);
    when(command.send()).thenReturn(future);
    return command;
  }
}
