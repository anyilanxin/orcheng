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

import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UserMetadataConstant;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * 网关侧租户归属校验（gRPC 与 REST 共享，R2-P0-10）：
 *
 * <ul>
 *   <li>调用方无授权元数据（未开启鉴权）或属于 {@code admin} 组：按请求原样放行；
 *   <li>已认证非管理员调用方：强制要求声明了有效 {@code tenantId}；省略目标租户时默认限定为调用方自身租户， 指定跨租户目标时抛出 {@link
 *       TenantAccessDeniedException}（gRPC 映射 {@code PERMISSION_DENIED}，REST 映射 HTTP {@code 403}）。
 * </ul>
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class TenantAuthorizationGuard {
  private TenantAuthorizationGuard() {}

  public static String normalizeTenant(final String tenantId) {
    return tenantId == null || tenantId.isBlank()
        ? TenantOwned.DEFAULT_TENANT_IDENTIFIER
        : tenantId;
  }

  public static boolean hasAdminGroup(final Map<String, Object> metadata) {
    if (metadata == null || metadata.isEmpty()) {
      return false;
    }
    final Object groups = metadata.get(UserMetadataConstant.GROUPS);
    if (groups instanceof final Collection<?> list) {
      for (final Object g : list) {
        if (g != null && "admin".equalsIgnoreCase(String.valueOf(g))) {
          return true;
        }
      }
    } else if (groups instanceof final String single) {
      return "admin".equalsIgnoreCase(single.trim());
    }
    return false;
  }

  /** 校验并解析单租户查询目标（如模板列表）：未开启鉴权或管理员原样返回 {@code requestedTenantId}； 非管理员未指定租户时收敛为调用方自身租户，指定异租户时拒绝。 */
  public static String resolveSingleTenant(
      final Map<String, Object> metadata,
      final String requestedTenantId,
      final String resourceDescription) {
    if (metadata == null || metadata.isEmpty() || hasAdminGroup(metadata)) {
      return requestedTenantId;
    }
    final String callerTenant = requireCallerTenant(metadata, resourceDescription);
    if (requestedTenantId == null || requestedTenantId.isBlank()) {
      return callerTenant;
    }
    final String normalizedRequested = normalizeTenant(requestedTenantId);
    if (!normalizedRequested.equals(callerTenant)) {
      throw new TenantAccessDeniedException(
          "操作人租户(" + callerTenant + ")无权跨租户(" + normalizedRequested + ")访问" + resourceDescription);
    }
    return callerTenant;
  }

  /**
   * 校验并解析多租户订阅/拉取列表（如 job 流与长轮询）：未开启鉴权或管理员原样返回 {@code requestedTenantIds}； 非管理员列表为空时默认收敛为 {@code
   * [callerTenant]}，列表中任意一项非调用方租户时拒绝。
   */
  public static List<String> resolveTenants(
      final Map<String, Object> metadata,
      final List<String> requestedTenantIds,
      final String resourceDescription) {
    if (metadata == null || metadata.isEmpty() || hasAdminGroup(metadata)) {
      return requestedTenantIds == null ? List.of() : requestedTenantIds;
    }
    final String callerTenant = requireCallerTenant(metadata, resourceDescription);
    if (requestedTenantIds == null || requestedTenantIds.isEmpty()) {
      return List.of(callerTenant);
    }
    for (final String tenantId : requestedTenantIds) {
      final String normalized = normalizeTenant(tenantId);
      if (!normalized.equals(callerTenant)) {
        throw new TenantAccessDeniedException(
            "操作人租户(" + callerTenant + ")无权跨租户(" + normalized + ")访问" + resourceDescription);
      }
    }
    return List.of(callerTenant);
  }

  private static String requireCallerTenant(
      final Map<String, Object> metadata, final String resourceDescription) {
    final Object raw = metadata.get(UserMetadataConstant.TENANT_ID);
    if (raw == null || String.valueOf(raw).isBlank()) {
      throw new TenantAccessDeniedException("缺少操作人租户身份，无权访问" + resourceDescription);
    }
    return normalizeTenant(String.valueOf(raw));
  }

  public static final class TenantAccessDeniedException extends RuntimeException {
    public TenantAccessDeniedException(final String message) {
      super(message);
    }
  }
}
