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
package com.anyilanxin.orcheng.gateway.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.anyilanxin.orcheng.broker.client.business.client.BusinessCommandClient;
import com.anyilanxin.orcheng.gateway.job.GatewayJobHub;
import com.anyilanxin.orcheng.gateway.rest.core.RequestAuthorizationHolder;
import com.anyilanxin.orcheng.gateway.rest.service.impl.JobServiceImpl;
import com.anyilanxin.orcheng.protocol.common.UserMetadataConstant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.Disposable;

/** R2-P0-10：验证 REST JobServiceImpl（pull / stream）的跨租户 403 拦截、默认租户收敛与管理员/免鉴权放行。 */
class JobTenantAuthorizationTest {
  private ScheduledExecutorService scheduler;
  private GatewayJobHub jobHub;
  private JobServiceImpl jobService;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    jobHub = new GatewayJobHub(scheduler, 50L);
    jobService = new JobServiceImpl(mock(BusinessCommandClient.class), jobHub);
  }

  @AfterEach
  void tearDown() {
    RequestAuthorizationHolder.clear();
    jobHub.close();
    scheduler.shutdownNow();
  }

  @Test
  void pullRejectsCrossTenantWith403() {
    final Map<String, Object> tenantA =
        Map.of(
            UserMetadataConstant.USER_ID, "u1",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("dev"));

    assertThatThrownBy(
            () ->
                jobService
                    .pull("payment", "w1", 5, 50L, 5_000L, List.of("tenant-b"), List.of())
                    .contextWrite(ctx -> ctx.put(RequestAuthorizationHolder.CONTEXT_KEY, tenantA))
                    .block())
        .isInstanceOf(ResponseStatusException.class)
        .satisfies(
            ex ->
                assertThat(((ResponseStatusException) ex).getStatusCode())
                    .isEqualTo(HttpStatus.FORBIDDEN));
  }

  @Test
  void streamRejectsCrossTenantWith403AndDefaultsToCallerTenant() {
    final Map<String, Object> tenantA =
        Map.of(
            UserMetadataConstant.USER_ID, "u1",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("dev"));

    assertThatThrownBy(
            () ->
                jobService
                    .stream("payment", "w1", 10, 5_000L, List.of("tenant-b"), List.of(), 30_000L)
                    .contextWrite(ctx -> ctx.put(RequestAuthorizationHolder.CONTEXT_KEY, tenantA))
                    .blockFirst())
        .isInstanceOf(ResponseStatusException.class)
        .satisfies(
            ex ->
                assertThat(((ResponseStatusException) ex).getStatusCode())
                    .isEqualTo(HttpStatus.FORBIDDEN));
    assertThat(jobHub.streamCount()).isZero();

    // 省略 tenantIds 时自动收敛为调用方自身租户 tenant-a
    final Disposable sub =
        jobService
            .stream("payment", "w1", 10, 5_000L, List.of(), List.of(), 30_000L)
            .contextWrite(ctx -> ctx.put(RequestAuthorizationHolder.CONTEXT_KEY, tenantA))
            .subscribe();
    try {
      assertThat(jobHub.streamCount()).isEqualTo(1);
      assertThat(jobHub.describe().getFirst().tenantIds()).containsExactly("tenant-a");
    } finally {
      sub.dispose();
    }
  }

  @Test
  void streamAllowsAdminForCrossTenantAndUnauthenticatedMode() {
    final Map<String, Object> admin =
        Map.of(
            UserMetadataConstant.USER_ID, "root",
            UserMetadataConstant.TENANT_ID, "tenant-a",
            UserMetadataConstant.GROUPS, List.of("admin"));

    final Disposable adminSub =
        jobService
            .stream("payment", "w-admin", 10, 5_000L, List.of("tenant-b"), List.of(), 30_000L)
            .contextWrite(ctx -> ctx.put(RequestAuthorizationHolder.CONTEXT_KEY, admin))
            .subscribe();
    final Disposable unauthSub =
        jobService
            .stream("payment", "w-open", 10, 5_000L, List.of("tenant-c"), List.of(), 30_000L)
            .subscribe();
    try {
      assertThat(jobHub.streamCount()).isEqualTo(2);
    } finally {
      adminSub.dispose();
      unauthSub.dispose();
    }
  }
}
