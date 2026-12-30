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
package com.anyilanxin.orcheng.engine.script.impl;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 脚本执行沙箱运行时限配置与守护线程池（ENG-P0-29 / ENG-P0-30）。
 *
 * <p>超时上限可通过系统属性 {@code orcheng.script.timeout-ms} 调整，默认 5000ms。
 */
public final class ScriptSandboxConfig {
  public static final long DEFAULT_TIMEOUT_MS = 5_000L;
  public static final int DEFAULT_MAX_ARRAY_LENGTH = 10_000;
  public static final int DEFAULT_MAX_PYTHON_WORKERS =
      Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
  public static final String PYTHON_ENABLED_PROP = "orcheng.script.python.enabled";
  public static final String PYTHON_ENABLED_ENV = "ORCHENG_SCRIPT_PYTHON_ENABLED";

  private static final String TIMEOUT_PROP = "orcheng.script.timeout-ms";
  private static final AtomicInteger WATCHDOG_SEQ = new AtomicInteger();
  private static final AtomicInteger PYTHON_SEQ = new AtomicInteger();

  public static final ScheduledExecutorService TIMEOUT_WATCHDOG =
      Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "orcheng-script-watchdog-" + WATCHDOG_SEQ.incrementAndGet());
        t.setDaemon(true);
        return t;
      });

  public static final ExecutorService PYTHON_EXECUTOR =
      new ThreadPoolExecutor(
          2,
          DEFAULT_MAX_PYTHON_WORKERS,
          60L,
          TimeUnit.SECONDS,
          new SynchronousQueue<>(),
          r -> {
            final Thread t = new Thread(r, "orcheng-python-eval-" + PYTHON_SEQ.incrementAndGet());
            t.setDaemon(true);
            return t;
          },
          new ThreadPoolExecutor.AbortPolicy());

  private ScriptSandboxConfig() {}

  public static long timeoutMillis() {
    final String raw = System.getProperty(TIMEOUT_PROP);
    if (raw == null || raw.isBlank()) {
      return DEFAULT_TIMEOUT_MS;
    }
    final long parsed = Long.parseLong(raw.trim());
    if (parsed <= 0) {
      throw new IllegalArgumentException(TIMEOUT_PROP + " must be positive: " + parsed);
    }
    return parsed;
  }

  /**
   * Jython（Python）脚本语言默认禁用（R2-P0-08）：仅在通过系统属性 {@value #PYTHON_ENABLED_PROP} 或环境变量 {@value
   * #PYTHON_ENABLED_ENV} 显式设为 {@code true} 时放行。
   */
  public static boolean isPythonEnabled() {
    final String prop = System.getProperty(PYTHON_ENABLED_PROP);
    if (prop != null && !prop.isBlank()) {
      return Boolean.parseBoolean(prop.trim());
    }
    final String env = System.getenv(PYTHON_ENABLED_ENV);
    if (env != null && !env.isBlank()) {
      return Boolean.parseBoolean(env.trim());
    }
    return false;
  }
}
