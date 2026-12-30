/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.gateway.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.anyilanxin.orcheng.configuration.gateway.GatewayAuthorizationCfg;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jose.jwk.source.ImmutableJWKSet;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** 回归测试：gRPC OIDC / 自定义鉴权启用时严禁信任客户端 x-authorization-metadata 头（ENG-P0-33）。 */
class AuthorizationMetadataInterceptorTest {
  private static RSAKey rsaKey;
  private static OidcTokenResolver oidcResolver;

  @BeforeAll
  static void initKeys() throws Exception {
    rsaKey = new RSAKeyGenerator(2048).keyID("k1").generate();
    final GatewayAuthorizationCfg cfg = new GatewayAuthorizationCfg();
    cfg.setEnabled(true);
    cfg.setIssuer("https://issuer.test");
    oidcResolver = new OidcTokenResolver(cfg, new ImmutableJWKSet<>(new JWKSet(rsaKey.toPublicJWK())));
  }

  @Test
  void oidcResolverFailsFastWhenEnabledWithoutJwksUri() {
    final GatewayAuthorizationCfg cfg = new GatewayAuthorizationCfg();
    cfg.setEnabled(true);
    cfg.setJwksUri("  ");
    assertThatThrownBy(() -> OidcTokenResolver.of(cfg))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("jwks-uri");
  }

  @Test
  void forgedAuthorizationMetadataHeaderRejectedWithUnauthenticatedWhenOidcEnabled() {
    final AuthorizationMetadataInterceptor interceptor =
        new AuthorizationMetadataInterceptor(null, oidcResolver);
    final Metadata headers = new Metadata();
    headers.put(
        AuthorizationMetadataContext.AUTHORIZATION_METADATA_HEADER,
        "{\"userId\":\"admin\",\"groups\":[\"admin\"]}");
    final ServerCall<Object, Object> call = mockCall();
    final ServerCallHandler<Object, Object> next = mockHandler();

    interceptor.interceptCall(call, headers, next);

    assertClosedUnauthenticated(call);
    verify(next, never()).startCall(any(), any());
  }

  @Test
  void forgedAuthorizationMetadataHeaderRejectedWhenCustomInterceptorEnabled() {
    final AuthorizationMetadataInterceptor interceptor =
        new AuthorizationMetadataInterceptor(token -> Map.of("userId", "u1"), null);
    final Metadata headers = new Metadata();
    headers.put(
        AuthorizationMetadataContext.AUTHORIZATION_METADATA_HEADER, "{\"userId\":\"admin\"}");
    final ServerCall<Object, Object> call = mockCall();
    final ServerCallHandler<Object, Object> next = mockHandler();

    interceptor.interceptCall(call, headers, next);

    assertClosedUnauthenticated(call);
    verify(next, never()).startCall(any(), any());
  }

  @Test
  void missingExpAndNotYetValidNbfAndExpiredTokensAreRejected() throws Exception {
    final AuthorizationMetadataInterceptor interceptor =
        new AuthorizationMetadataInterceptor(null, oidcResolver);

    // 缺 exp
    final String noExp =
        sign(
            new JWTClaimsSet.Builder()
                .issuer("https://issuer.test")
                .subject("alice")
                .build());
    verifyTokenRejected(interceptor, noExp);

    // 过期
    final String expired =
        sign(
            new JWTClaimsSet.Builder()
                .issuer("https://issuer.test")
                .subject("alice")
                .expirationTime(Date.from(Instant.now().minusSeconds(60)))
                .build());
    verifyTokenRejected(interceptor, expired);

    // nbf 在未来
    final String futureNbf =
        sign(
            new JWTClaimsSet.Builder()
                .issuer("https://issuer.test")
                .subject("alice")
                .notBeforeTime(Date.from(Instant.now().plusSeconds(300)))
                .expirationTime(Date.from(Instant.now().plusSeconds(600)))
                .build());
    verifyTokenRejected(interceptor, futureNbf);
  }

  @Test
  void validOidcBearerTokenPopulatesContext() throws Exception {
    final AuthorizationMetadataInterceptor interceptor =
        new AuthorizationMetadataInterceptor(null, oidcResolver);
    final String valid =
        sign(
            new JWTClaimsSet.Builder()
                .issuer("https://issuer.test")
                .subject("alice")
                .expirationTime(Date.from(Instant.now().plusSeconds(300)))
                .build());
    final Metadata headers = new Metadata();
    headers.put(AuthorizationMetadataContext.AUTHORIZATION_HEADER, "Bearer " + valid);
    final ServerCall<Object, Object> call = mockCall();
    final AtomicReference<Map<String, Object>> captured = new AtomicReference<>();

    interceptor.interceptCall(
        call,
        headers,
        (c, h) -> {
          captured.set(AuthorizationMetadataContext.AUTHORIZATION_METADATA.get());
          return new ServerCall.Listener<>() {};
        });

    assertThat(captured.get()).containsEntry("userId", "alice");
    verify(call, never()).close(any(), any());
  }

  private static String sign(final JWTClaimsSet claims) throws Exception {
    final SignedJWT jwt =
        new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("k1").build(), claims);
    jwt.sign(new RSASSASigner(rsaKey));
    return jwt.serialize();
  }

  private static void verifyTokenRejected(
      final AuthorizationMetadataInterceptor interceptor, final String token) {
    final Metadata headers = new Metadata();
    headers.put(AuthorizationMetadataContext.AUTHORIZATION_HEADER, "Bearer " + token);
    final ServerCall<Object, Object> call = mockCall();
    final ServerCallHandler<Object, Object> next = mockHandler();
    interceptor.interceptCall(call, headers, next);
    assertClosedUnauthenticated(call);
    verify(next, never()).startCall(any(), any());
  }

  private static void assertClosedUnauthenticated(final ServerCall<Object, Object> call) {
    final ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
    verify(call).close(statusCaptor.capture(), any(Metadata.class));
    assertThat(statusCaptor.getValue().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
  }

  @SuppressWarnings("unchecked")
  private static ServerCall<Object, Object> mockCall() {
    return mock(ServerCall.class);
  }

  @SuppressWarnings("unchecked")
  private static ServerCallHandler<Object, Object> mockHandler() {
    return mock(ServerCallHandler.class);
  }
}
