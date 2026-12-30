/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.bundle.healthcheck;

import java.net.HttpURLConnection;
import java.net.URI;

/**
 * Lightweight health check command that can be invoked as a standalone Java process by Docker
 * HEALTHCHECK. This is necessary because hardened base images do not include wget or curl.
 *
 * <p>Checks the Spring Boot Actuator readiness endpoint and exits with code 0 on success (HTTP 200)
 * or code 1 on failure.
 *
 * <p>The health check URL can be configured via environment variables:
 *
 * <ul>
 *   <li>{@code HEALTHCHECK_URL} — full URL override; if set, all other variables are ignored
 *   <li>{@code MANAGEMENT_SERVER_PORT} — if set, takes precedence over {@code SERVER_PORT}
 *   <li>{@code SERVER_PORT} — defaults to {@code 8080}
 *   <li>{@code MANAGEMENT_SERVER_BASE_PATH} — defaults to {@code /actuator}
 * </ul>
 */
public class HealthCheckCommand {

  public static void main(String[] args) {
    HttpURLConnection connection = null;
    try {
      String url = resolveUrl();

      connection = (HttpURLConnection) URI.create(url).toURL().openConnection();
      connection.setRequestMethod("GET");
      connection.setConnectTimeout(5000);
      connection.setReadTimeout(5000);

      int responseCode = connection.getResponseCode();
      if (responseCode == HttpURLConnection.HTTP_OK) {
        System.exit(0);
      } else {
        System.err.println("Health check failed with HTTP status: " + responseCode);
        System.exit(1);
      }
    } catch (Exception e) {
      System.err.println("Health check failed: " + e.getMessage());
      System.exit(1);
    } finally {
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  private static String resolveUrl() {
    String url = System.getenv("HEALTHCHECK_URL");
    if (url != null && !url.isBlank()) {
      return url;
    }
    String port = System.getenv("MANAGEMENT_SERVER_PORT");
    if (port == null || port.isBlank()) {
      port = System.getenv("SERVER_PORT");
    }
    if (port == null || port.isBlank()) {
      port = "8080";
    }
    String basePath = System.getenv("MANAGEMENT_SERVER_BASE_PATH");
    if (basePath == null || basePath.isBlank()) {
      basePath = "/actuator";
    }
    if (basePath.endsWith("/")) {
      basePath = basePath.substring(0, basePath.length() - 1);
    }
    return "http://localhost:" + port + basePath + "/health/readiness";
  }
}
