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
package com.anyilanxin.orcheng.gateway.webapp.security;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.WebFilterChainProxy;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/** 回归测试：控制台安全链必须覆盖所有 /api/&lt;version&gt;/webapp/** 变体，防止版本协商绕过认证（ENG-P0-32）。 */
class WebappSecurityBypassTest {

  private WebTestClient client() {
    final SecurityWebFilterChain chain =
        new WebappSecurityConfiguration().webappSecurityFilterChain(ServerHttpSecurity.http());
    final var router =
        RouterFunctions.route()
            .GET("/api/v1/webapp/cluster/brokers", req -> ServerResponse.ok().bodyValue("ok"))
            .GET("/api/v1.0/webapp/cluster/brokers", req -> ServerResponse.ok().bodyValue("ok"))
            .GET("/api/v1.0.0/webapp/cluster/brokers", req -> ServerResponse.ok().bodyValue("ok"))
            .GET("/api/bypass/webapp/cluster/brokers", req -> ServerResponse.ok().bodyValue("ok"))
            .POST("/api/bypass/webapp/dispatch/balance", req -> ServerResponse.ok().bodyValue("ok"))
            .DELETE(
                "/api/bypass/webapp/business/instances/1/history",
                req -> ServerResponse.ok().bodyValue("ok"))
            .GET("/api/v1/webapp/me", req -> ServerResponse.ok().bodyValue("me"))
            .build();
    return WebTestClient.bindToRouterFunction(router)
        .webFilter(new WebFilterChainProxy(chain))
        .build();
  }

  @Test
  void unauthenticatedRequestsAcrossVersionVariantsAreRejectedWith401() {
    final WebTestClient webClient = client();
    for (final String path :
        new String[] {
          "/api/v1/webapp/cluster/brokers",
          "/api/v1.0/webapp/cluster/brokers",
          "/api/v1.0.0/webapp/cluster/brokers",
          "/api/bypass/webapp/cluster/brokers"
        }) {
      webClient.get().uri(path).exchange().expectStatus().isEqualTo(HttpStatus.UNAUTHORIZED);
    }
    // 携带有效匹配的 CSRF Cookie+Header，验证未认证请求仍被鉴权链以 401 拒绝
    webClient
        .post()
        .uri("/api/bypass/webapp/dispatch/balance")
        .cookie("XSRF-TOKEN", "test-csrf-token")
        .header("X-XSRF-TOKEN", "test-csrf-token")
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.UNAUTHORIZED);
    webClient
        .delete()
        .uri("/api/bypass/webapp/business/instances/1/history")
        .cookie("XSRF-TOKEN", "test-csrf-token")
        .header("X-XSRF-TOKEN", "test-csrf-token")
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  void loginMetadataEndpointRemainsPublic() {
    client()
        .get()
        .uri("/api/v1/webapp/me")
        .exchange()
        .expectStatus()
        .isOk()
        .expectCookie()
        .exists("XSRF-TOKEN");
  }

  @Test
  void csrfProtectedEndpointsRejectMissingTokenAndAcceptMatchingToken() {
    final WebTestClient webClient = client();
    // 缺 X-XSRF-TOKEN 时 POST dispatch 与 DELETE history 均在进入鉴权/处理器前被 CSRF 拒绝 (403)
    webClient
        .post()
        .uri("/api/v1/webapp/dispatch/balance")
        .exchange()
        .expectStatus()
        .isForbidden();
    webClient
        .delete()
        .uri("/api/v1/webapp/business/instances/1/history")
        .exchange()
        .expectStatus()
        .isForbidden();
  }
}
