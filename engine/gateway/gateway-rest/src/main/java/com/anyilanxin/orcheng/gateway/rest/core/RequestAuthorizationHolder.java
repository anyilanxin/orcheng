/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

import java.util.Map;

/**
 * REST 请求授权元数据线程持有器（对齐 {@link RequestLanguageHolder}）：由 {@link AuthorizationWebFilter}
 * 在请求处理前写入、结束时清除，供 {@code AuthorizationAwareBrokerClient} 统一盖章进 {@code BrokerRequest}。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class RequestAuthorizationHolder {
  private static final ThreadLocal<Map<String, Object>> CURRENT = new ThreadLocal<>();

  private RequestAuthorizationHolder() {}

  public static void set(final Map<String, Object> metadata) {
    if (metadata == null || metadata.isEmpty()) {
      CURRENT.remove();
    } else {
      CURRENT.set(metadata);
    }
  }

  public static void clear() {
    CURRENT.remove();
  }

  public static Map<String, Object> current() {
    final Map<String, Object> value = CURRENT.get();
    return value == null ? Map.of() : value;
  }
}
