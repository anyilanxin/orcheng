/*
 * Copyright camunda-community-hub contributors
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.connector.script;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.function.Function;

/**
 * 脚本资源加载器（ENG-P0-37 加固）。
 *
 * <p>默认仅允许安全的 {@code classpath:} 资源加载；{@code file:} 与外部 {@code http(s):} URL 默认关闭，
 * 须通过显式配置开启，并附带规范化路径越界校验与基础 SSRF / 超时 / 体积限制。
 */
public class ScriptResourceProvider {

  private static final String ALLOW_FILE_PROP = "orcheng.connector.script.allow-file-resources";
  private static final String ALLOW_FILE_ENV = "ORCHENG_CONNECTOR_SCRIPT_ALLOW_FILE_RESOURCES";
  private static final String FILE_BASE_DIR_PROP = "orcheng.connector.script.file-base-dir";
  private static final String FILE_BASE_DIR_ENV = "ORCHENG_CONNECTOR_SCRIPT_FILE_BASE_DIR";
  private static final String ALLOW_URL_PROP = "orcheng.connector.script.allow-url-resources";
  private static final String ALLOW_URL_ENV = "ORCHENG_CONNECTOR_SCRIPT_ALLOW_URL_RESOURCES";

  private static final int URL_TIMEOUT_MS = 5_000;
  private static final int MAX_SCRIPT_BYTES = 1024 * 1024;

  private final boolean allowFileResources;
  private final Path allowedFileBaseDir;
  private final boolean allowUrlResources;

  private final ResourceLoader[] resourceLoaders =
      new ResourceLoader[] {
        new ResourceLoader("classpath", this::loadFromClassPath),
        new ResourceLoader("file", this::loadFromFile)
      };

  public ScriptResourceProvider() {
    this(
        readBooleanFlag(ALLOW_FILE_PROP, ALLOW_FILE_ENV),
        readPathFlag(FILE_BASE_DIR_PROP, FILE_BASE_DIR_ENV),
        readBooleanFlag(ALLOW_URL_PROP, ALLOW_URL_ENV));
  }

  public ScriptResourceProvider(
      boolean allowFileResources, Path allowedFileBaseDir, boolean allowUrlResources) {
    this.allowFileResources = allowFileResources;
    this.allowedFileBaseDir = allowedFileBaseDir;
    this.allowUrlResources = allowUrlResources;
  }

  public String provideScript(String scriptResource) {
    if (scriptResource == null) {
      throw new IllegalStateException("scriptResource must not be null");
    }
    for (ResourceLoader loader : resourceLoaders) {
      if (is(loader.identifier(), scriptResource)) {
        return loader
            .strategy()
            .apply(scriptResource.substring(loader.identifier().length() + 1).trim());
      }
    }
    return loadFromUrl(scriptResource);
  }

  private boolean is(String resourceType, String scriptResource) {
    return scriptResource.startsWith(resourceType + ":");
  }

  private String loadFromClassPath(String scriptResource) {
    if (scriptResource.isBlank()
        || scriptResource.startsWith("/")
        || scriptResource.contains("..")) {
      throw new SecurityException("Invalid classpath script resource: " + scriptResource);
    }
    try (InputStream in = this.getClass().getClassLoader().getResourceAsStream(scriptResource)) {
      if (in == null) {
        throw new NullPointerException(String.format("No resource found for '%s'", scriptResource));
      }
      return readBounded(in);
    } catch (SecurityException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(
          String.format(
              "An exception happened while loading resource '%s' from the classpath",
              scriptResource),
          e);
    }
  }

  private String loadFromFile(String scriptResource) {
    if (!allowFileResources) {
      throw new SecurityException(
          "Loading scripts from 'file:' resources is disabled by default");
    }
    if (allowedFileBaseDir == null) {
      throw new SecurityException(
          "Loading scripts from 'file:' resources requires an explicit allowed base directory");
    }
    try {
      final Path baseReal = allowedFileBaseDir.toRealPath();
      final Path target =
          Path.of(scriptResource).isAbsolute()
              ? Path.of(scriptResource).toRealPath()
              : baseReal.resolve(scriptResource).normalize().toRealPath();
      if (!target.startsWith(baseReal)) {
        throw new SecurityException(
            "Script file path escapes allowed base directory: " + scriptResource);
      }
      try (InputStream in = Files.newInputStream(target)) {
        return readBounded(in);
      }
    } catch (SecurityException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(
          String.format(
              "An exception happened while loading resource '%s' from the file system",
              scriptResource),
          e);
    }
  }

  private String loadFromUrl(String scriptResource) {
    if (!allowUrlResources) {
      throw new SecurityException(
          "Loading scripts from external URL resources is disabled by default");
    }
    try {
      final URI uri = URI.create(scriptResource);
      final String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
      if (!"http".equals(scheme) && !"https".equals(scheme)) {
        throw new SecurityException("Unsupported script URL scheme: " + scheme);
      }
      final String host = uri.getHost();
      if (host == null || host.isBlank()) {
        throw new SecurityException("Script URL host must not be blank: " + scriptResource);
      }
      validatePublicHost(host);

      final URL scriptUrl = uri.toURL();
      final HttpURLConnection conn = (HttpURLConnection) scriptUrl.openConnection();
      conn.setInstanceFollowRedirects(false);
      conn.setConnectTimeout(URL_TIMEOUT_MS);
      conn.setReadTimeout(URL_TIMEOUT_MS);
      try {
        final int status = conn.getResponseCode();
        if (status < 200 || status >= 300) {
          throw new RuntimeException(
              "Failed to load script resource from URL, HTTP status: " + status);
        }
        try (InputStream in = conn.getInputStream()) {
          return readBounded(in);
        }
      } finally {
        conn.disconnect();
      }
    } catch (SecurityException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(
          String.format(
              "An exception happened while loading resource '%s' from a URL", scriptResource),
          e);
    }
  }

  private static void validatePublicHost(String host) throws IOException {
    final InetAddress[] addresses = InetAddress.getAllByName(host);
    if (addresses.length == 0) {
      throw new SecurityException("Script URL host resolved to no addresses: " + host);
    }
    for (InetAddress addr : addresses) {
      if (addr.isAnyLocalAddress()
          || addr.isLoopbackAddress()
          || addr.isLinkLocalAddress()
          || addr.isSiteLocalAddress()
          || addr.isMulticastAddress()) {
        throw new SecurityException(
            "Script URL host resolves to a restricted address: " + host);
      }
    }
  }

  private static String readBounded(InputStream in) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final byte[] buf = new byte[4096];
    int total = 0;
    int read;
    while ((read = in.read(buf)) != -1) {
      total += read;
      if (total > MAX_SCRIPT_BYTES) {
        throw new SecurityException(
            "Script resource exceeds maximum allowed size of " + MAX_SCRIPT_BYTES + " bytes");
      }
      out.write(buf, 0, read);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  private static boolean readBooleanFlag(String prop, String env) {
    final String sys = System.getProperty(prop);
    if (sys != null && !sys.isBlank()) {
      return Boolean.parseBoolean(sys.trim());
    }
    final String envVal = System.getenv(env);
    return envVal != null && Boolean.parseBoolean(envVal.trim());
  }

  private static Path readPathFlag(String prop, String env) {
    final String sys = System.getProperty(prop);
    if (sys != null && !sys.isBlank()) {
      return Path.of(sys.trim());
    }
    final String envVal = System.getenv(env);
    return envVal != null && !envVal.isBlank() ? Path.of(envVal.trim()) : null;
  }

  private record ResourceLoader(String identifier, Function<String, String> strategy) {}
}
