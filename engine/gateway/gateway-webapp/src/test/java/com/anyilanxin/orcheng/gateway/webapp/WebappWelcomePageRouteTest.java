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
package com.anyilanxin.orcheng.gateway.webapp;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * {@link WebappWebFluxConfiguration#webappWelcomePage()} 路由语义：根路径 302 进控制台，{@code /webapp} 首页转发保持 200。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class WebappWelcomePageRouteTest {

  private WebTestClient client() {
    final WebappWebFluxConfiguration configuration = new WebappWebFluxConfiguration();
    return WebTestClient.bindToRouterFunction(configuration.webappWelcomePage()).build();
  }

  @Test
  void rootRedirectsTemporarilyToWebapp() {
    client()
        .get()
        .uri("/")
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.TEMPORARY_REDIRECT)
        .expectHeader()
        .valueEquals("Location", "/webapp/");
  }

  @Test
  void webappWelcomeStillServesIndexHtml() {
    client().get().uri("/webapp").exchange().expectStatus().isOk();
  }
}
