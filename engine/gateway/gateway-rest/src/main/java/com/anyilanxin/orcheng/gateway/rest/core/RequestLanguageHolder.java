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
package com.anyilanxin.orcheng.gateway.rest.core;

import com.anyilanxin.orcheng.protocol.common.LanguageType;
import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ThreadLocalAccessor;
import reactor.core.publisher.Hooks;

/**
 * REST 请求语言持有器：经 Reactor Context + Micrometer {@link ContextRegistry} 自动传播， 避免在 Netty EventLoop 上裸写
 * ThreadLocal 造成跨请求串值与泄漏。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RequestLanguageHolder {
  public static final String CONTEXT_KEY = "orcheng.rest.language";
  private static final ThreadLocal<LanguageType> CURRENT = new ThreadLocal<>();

  static {
    ContextRegistry.getInstance()
        .registerThreadLocalAccessor(
            new ThreadLocalAccessor<LanguageType>() {
              @Override
              public Object key() {
                return CONTEXT_KEY;
              }

              @Override
              public LanguageType getValue() {
                return CURRENT.get();
              }

              @Override
              public void setValue(final LanguageType value) {
                set(value);
              }

              @Override
              public void setValue() {
                clear();
              }
            });
    Hooks.enableAutomaticContextPropagation();
  }

  private RequestLanguageHolder() {}

  public static void ensureRegistered() {}

  /** 写入当前线程语言；null/UNSET 清理 ThreadLocal */
  static void set(final LanguageType language) {
    if (language == null || language == LanguageType.UNSET) {
      CURRENT.remove();
    } else {
      CURRENT.set(language);
    }
  }

  /** 清除当前线程语言 */
  static void clear() {
    CURRENT.remove();
  }

  /**
   * @return 当前请求上下文的请求语言；非请求作用域或未携带头时为 {@link LanguageType#UNSET}
   */
  public static LanguageType current() {
    final LanguageType value = CURRENT.get();
    return value == null ? LanguageType.UNSET : value;
  }
}
