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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.gateway.rest.core;

import com.anyilanxin.orcheng.configuration.gateway.GatewayAuthorizationCfg;
import com.anyilanxin.orcheng.configuration.gateway.GatewayCfg;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationInterceptor;
import com.anyilanxin.orcheng.gateway.grpc.AuthorizationMetadataInterceptor;
import com.anyilanxin.orcheng.gateway.grpc.OidcTokenResolver;
import com.anyilanxin.orcheng.utils.jar.ExternalJarRepository;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * REST 业务 API 授权 WebFilter：复用 gRPC 侧 {@link AuthorizationMetadataInterceptor} 与 {@link
 * OidcTokenResolver} 统一认证逻辑，仅拦截 {@code /api/v1/**}（排除拥有独立 Session 安全链的 {@code /api/v1/webapp/**}）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@Component
public final class AuthorizationWebFilter implements WebFilter {
  private final AuthorizationMetadataInterceptor interceptor;

  public AuthorizationWebFilter(final ObjectProvider<GatewayCfg> gatewayCfgProvider) {
    final GatewayCfg gatewayCfg = gatewayCfgProvider.getIfAvailable();
    final GatewayAuthorizationCfg authCfg =
        gatewayCfg == null ? null : gatewayCfg.getAuthorization();
    this.interceptor =
        new AuthorizationMetadataInterceptor(
            mountCustomInterceptor(authCfg), OidcTokenResolver.of(authCfg));
  }

  @Override
  public Mono<Void> filter(final ServerWebExchange exchange, final WebFilterChain chain) {
    final String path = exchange.getRequest().getPath().value();
    if (!path.startsWith("/api/")
        || path.startsWith("/api/v1/webapp/")
        || path.equals("/api/v1/webapp")) {
      return chain.filter(exchange);
    }
    final var headers = exchange.getRequest().getHeaders();
    final Map<String, Object> metadata;
    try {
      metadata =
          interceptor.extractMetadata(
              headers.getFirst("authorization"), headers.getFirst("x-authorization-metadata"));
    } catch (final Exception e) {
      final var response = exchange.getResponse();
      response.setStatusCode(HttpStatus.UNAUTHORIZED);
      response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
      final byte[] body =
          ("{\"code\":401,\"success\":false,\"message\":\""
                  + escapeJson(e.getMessage())
                  + "\",\"data\":null,\"timestamp\":0}")
              .getBytes(StandardCharsets.UTF_8);
      return response.writeWith(Mono.just(response.bufferFactory().wrap(body)));
    }
    RequestAuthorizationHolder.ensureRegistered();
    if (metadata.isEmpty()) {
      return chain
          .filter(exchange)
          .contextWrite(ctx -> ctx.delete(RequestAuthorizationHolder.CONTEXT_KEY));
    }
    return chain
        .filter(exchange)
        .contextWrite(ctx -> ctx.put(RequestAuthorizationHolder.CONTEXT_KEY, metadata));
  }

  private static AuthorizationInterceptor mountCustomInterceptor(
      final GatewayAuthorizationCfg cfg) {
    if (cfg == null
        || cfg.getInterceptor() == null
        || cfg.getInterceptor().getClassName() == null
        || cfg.getInterceptor().getClassName().isBlank()) {
      return null;
    }
    final var interceptorCfg = cfg.getInterceptor();
    try {
      final ClassLoader classLoader =
          interceptorCfg.isExternal()
              ? new ExternalJarRepository().load(interceptorCfg.getJarPath())
              : AuthorizationInterceptor.class.getClassLoader();
      final Class<?> clazz = Class.forName(interceptorCfg.getClassName(), true, classLoader);
      return (AuthorizationInterceptor) clazz.getDeclaredConstructor().newInstance();
    } catch (final Exception e) {
      throw new IllegalStateException(
          "Failed to load gateway REST authorization interceptor: " + interceptorCfg.getClassName(),
          e);
    }
  }

  private static String escapeJson(final String message) {
    if (message == null) {
      return "unauthorized";
    }
    return message.replace("\\", "\\\\").replace("\"", "\\\"");
  }
}
