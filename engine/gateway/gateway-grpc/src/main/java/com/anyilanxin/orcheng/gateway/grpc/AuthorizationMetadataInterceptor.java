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
package com.anyilanxin.orcheng.gateway.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

/**
 * 授权元数据拦截器：把请求头身份转换成授权元数据 Map 放进调用 {@link Context}。
 *
 * <p>安全边界（ENG-P0-33）：
 *
 * <ul>
 *   <li>当挂载了自定义授权拦截器或启用了内置 OIDC 验签（{@code customInterceptor != null || oidcResolver != null}）时，
 *       严禁信任客户端传入的 {@code x-authorization-metadata} 请求头（携带即以 {@code UNAUTHENTICATED} 拒绝），
 *       身份仅允许从验签后的 Bearer token 派生；缺少 Bearer token 亦以 {@code UNAUTHENTICATED} 拒绝。
 *   <li>仅当两者均未启用（内网信任上游网关模式）时，才接受 {@code x-authorization-metadata} 或免验签 Bearer JWT payload。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class AuthorizationMetadataInterceptor implements ServerInterceptor {
  private final AuthorizationInterceptor customInterceptor;
  private final OidcTokenResolver oidcResolver;

  /**
   * @param customInterceptor 自定义授权拦截器（token→授权元数据统一转换）；null 表示未挂载
   * @param oidcResolver 内置 OAuth2 验签解析器；null 表示未启用
   */
  public AuthorizationMetadataInterceptor(
      final AuthorizationInterceptor customInterceptor, final OidcTokenResolver oidcResolver) {
    this.customInterceptor = customInterceptor;
    this.oidcResolver = oidcResolver;
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      final ServerCall<ReqT, RespT> call,
      final Metadata headers,
      final ServerCallHandler<ReqT, RespT> next) {
    final Map<String, Object> metadata;
    try {
      metadata = extractMetadata(headers);
    } catch (final Exception e) {
      call.close(Status.UNAUTHENTICATED.withDescription(e.getMessage()), new Metadata());
      return new ServerCall.Listener<>() {};
    }
    final Context context =
        Context.current().withValue(AuthorizationMetadataContext.AUTHORIZATION_METADATA, metadata);
    return Contexts.interceptCall(context, call, headers, next);
  }

  private Map<String, Object> extractMetadata(final Metadata headers) {
    return extractMetadata(
        headers.get(AuthorizationMetadataContext.AUTHORIZATION_HEADER),
        headers.get(AuthorizationMetadataContext.AUTHORIZATION_METADATA_HEADER));
  }

  /** 复用于 gRPC 与 REST 网关的统一认证与元数据提取逻辑。 */
  public Map<String, Object> extractMetadata(
      final String authorizationHeader, final String metadataJson) {
    final boolean authEnabled = customInterceptor != null || oidcResolver != null;
    if (authEnabled) {
      if (metadataJson != null && !metadataJson.isBlank()) {
        throw new IllegalArgumentException(
            "x-authorization-metadata header is rejected when gateway authentication is enabled");
      }
      final String token = extractBearerToken(authorizationHeader);
      if (token == null) {
        throw new IllegalArgumentException("Missing Authorization Bearer token");
      }
      if (customInterceptor != null) {
        final Map<String, Object> metadata = customInterceptor.toAuthorizationMetadata(token);
        return metadata == null ? Map.of() : metadata;
      }
      return oidcResolver.resolve(token);
    }
    if (metadataJson != null && !metadataJson.isBlank()) {
      return AuthorizationMetadataContext.parseJson(metadataJson);
    }
    final String token = extractBearerToken(authorizationHeader);
    return token == null ? Map.of() : jwtClaims(token);
  }

  private static String extractBearerToken(final String authorization) {
    if (authorization != null
        && authorization.regionMatches(true, 0, "Bearer ", 0, "Bearer ".length())) {
      return authorization.substring("Bearer ".length()).trim();
    }
    return null;
  }

  /** 解码 JWT payload claims（不校验签名）：格式非法直接失败，不做静默降级 */
  private static Map<String, Object> jwtClaims(final String token) {
    final int first = token.indexOf('.');
    final int last = token.lastIndexOf('.');
    if (first < 0 || last <= first) {
      throw new IllegalArgumentException("非法 Bearer token：不是 JWT 格式");
    }
    final byte[] decoded = Base64.getUrlDecoder().decode(token.substring(first + 1, last));
    final Map<String, Object> metadata =
        AuthorizationMetadataContext.parseJson(new String(decoded, StandardCharsets.UTF_8));
    AuthorizationMetadataContext.alignUserId(metadata);
    return metadata;
  }
}
