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

import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ThreadLocalAccessor;
import java.util.Map;
import reactor.core.publisher.Hooks;

/**
 * REST 请求授权元数据持有器：经 Reactor Context + Micrometer {@link ContextRegistry} 自动传播， 避免在 Netty EventLoop
 * 上直接 set ThreadLocal 产生跨请求串用或在 {@code @RequestBody} 异步解码切线程时丢失身份。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class RequestAuthorizationHolder {
  public static final String CONTEXT_KEY = "orcheng.rest.authorization.metadata";
  private static final ThreadLocal<Map<String, Object>> CURRENT = new ThreadLocal<>();

  static {
    ContextRegistry.getInstance()
        .registerThreadLocalAccessor(
            new ThreadLocalAccessor<Map<String, Object>>() {
              @Override
              public Object key() {
                return CONTEXT_KEY;
              }

              @Override
              public Map<String, Object> getValue() {
                return CURRENT.get();
              }

              @Override
              public void setValue(final Map<String, Object> value) {
                set(value);
              }

              @Override
              public void setValue() {
                clear();
              }
            });
    Hooks.enableAutomaticContextPropagation();
  }

  private RequestAuthorizationHolder() {}

  public static void ensureRegistered() {
    // 触发类初始化注册 ThreadLocalAccessor 并开启 Reactor 自动上下文传播
  }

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
