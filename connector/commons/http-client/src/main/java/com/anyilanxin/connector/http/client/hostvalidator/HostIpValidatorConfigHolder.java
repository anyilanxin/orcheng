/*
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
package com.anyilanxin.connector.http.client.hostvalidator;

import java.util.List;
import java.util.Objects;

/**
 * 静态配置持有器，参照 {@link com.anyilanxin.connector.http.client.authentication.OAuthTokenCacheHolder} 模式，将
 * Spring 管理的 {@code orcheng.connector.validation.hosts.*} 配置桥接至无 Spring 依赖的 HTTP 客户端与连接器。
 */
public final class HostIpValidatorConfigHolder {

  private static final VerifiedHostValidator.Config DISABLED =
      new VerifiedHostValidator.Config(false, List.of(), List.of(), false, false);

  private static volatile VerifiedHostValidator.Config config = DISABLED;

  private HostIpValidatorConfigHolder() {}

  public static void set(final VerifiedHostValidator.Config newConfig) {
    config = Objects.requireNonNull(newConfig, "config must not be null");
  }

  public static VerifiedHostValidator.Config get() {
    return config;
  }

  public static void reset() {
    config = DISABLED;
  }
}
