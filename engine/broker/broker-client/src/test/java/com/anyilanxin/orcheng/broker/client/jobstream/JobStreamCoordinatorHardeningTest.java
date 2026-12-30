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
package com.anyilanxin.orcheng.broker.client.jobstream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.PushResult;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.StreamPush;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.SubscriptionSnapshot;
import com.anyilanxin.orcheng.cluster.cluster.MemberId;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterCommunicationService;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterEventService;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** {@link JobStreamCoordinator} 加固回归测试：epoch 合并、租户匹配、发送异常兜底、熔断与失败流排除、广播节流。 */
class JobStreamCoordinatorHardeningTest {
  private ActorScheduler scheduler;
  private ClusterCommunicationService communication;
  private JobStreamCoordinator coordinator;

  @BeforeEach
  void setUp() {
    scheduler = ActorScheduler.newActorScheduler().setCpuBoundActorThreadCount(1).build();
    scheduler.start();
    communication = mock(ClusterCommunicationService.class);
    coordinator = new JobStreamCoordinator(communication);
    scheduler.submitActor(coordinator).join();
  }

  @AfterEach
  void tearDown() {
    coordinator.close();
    scheduler.close();
  }

  @Test
  void newerEpochOverridesLowerGeneration() throws Exception {
    final MemberId gw = MemberId.from("gw-1");
    coordinator.applySnapshot(
        gw,
        new SubscriptionSnapshot(
            100L,
            50L,
            List.of(
                new SubscriptionSnapshot.Aggregate(
                    "pay",
                    List.of(
                        new SubscriptionSnapshot.Session(
                            1, "w1", 10_000, List.of("<default>"), List.of()))))));
    // 网关快速重启后 epoch 变大、generation 归零（1 < 50），仍必须被接受
    awaitUntil(() -> coordinator.select(1L, "pay", "<default>").isPresent());
    coordinator.applySnapshot(
        gw,
        new SubscriptionSnapshot(
            200L,
            1L,
            List.of(
                new SubscriptionSnapshot.Aggregate(
                    "pay",
                    List.of(
                        new SubscriptionSnapshot.Session(
                            2, "w2", 10_000, List.of("tenant-a"), List.of("orderId")))))));
    awaitUntil(() -> coordinator.select(1L, "pay", "tenant-a").isPresent());
    // 同 epoch 下旧代次（0 < 1）必须忽略
    coordinator.applySnapshot(gw, new SubscriptionSnapshot(200L, 0L, List.of()));
    Thread.sleep(50);

    assertThat(coordinator.select(1L, "pay", "<default>")).isEmpty();
    final var selected = coordinator.select(1L, "pay", "tenant-a");
    assertThat(selected).isPresent();
    assertThat(selected.get().sessionId()).isEqualTo(2L);
    assertThat(selected.get().fetchVariables()).containsExactly("orderId");
  }

  @Test
  void syncSendExceptionTriggersFailureHandlerAndContinuesDraining() throws Exception {
    final AtomicInteger calls = new AtomicInteger();
    final List<Long> failedKeys = new CopyOnWriteArrayList<>();
    final CountDownLatch secondSent = new CountDownLatch(1);
    final CountDownLatch failedLatch = new CountDownLatch(1);

    when(communication.send(eq(JobStreamSubjects.PUSH), any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("send queue full");
              }
              secondSent.countDown();
              return CompletableFuture.completedFuture(PushResult.ok());
            });
    coordinator.setFailureHandler(
        (push, err) -> {
          failedKeys.add(push.jobKey());
          failedLatch.countDown();
        });

    coordinator.enqueue("gw-1", pushOf(101, 1));
    coordinator.enqueue("gw-1", pushOf(102, 2));

    assertThat(failedLatch.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(secondSent.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(failedKeys).containsExactly(101L);
  }

  @Test
  void circuitBreakerSkipsRepeatedlyFailingGatewayAndExcludesFailedSession() throws Exception {
    final MemberId gwBad = MemberId.from("gw-bad");
    final MemberId gwGood = MemberId.from("gw-good");
    coordinator.applySnapshot(
        gwBad,
        new SubscriptionSnapshot(
            1L,
            1L,
            List.of(
                new SubscriptionSnapshot.Aggregate(
                    "order",
                    List.of(
                        new SubscriptionSnapshot.Session(
                            1, "w-bad", 10_000, List.of("<default>"), List.of()))))));
    coordinator.applySnapshot(
        gwGood,
        new SubscriptionSnapshot(
            1L,
            1L,
            List.of(
                new SubscriptionSnapshot.Aggregate(
                    "order",
                    List.of(
                        new SubscriptionSnapshot.Session(
                            2, "w-good", 10_000, List.of("<default>"), List.of()))))));
    awaitUntil(() -> coordinator.mergedByType().getOrDefault("order", List.of()).size() == 2);

    final CountDownLatch failures = new CountDownLatch(3);
    coordinator.setFailureHandler((push, err) -> failures.countDown());
    when(communication.send(eq(JobStreamSubjects.PUSH), any(), any(), any(), eq(gwBad), any()))
        .thenReturn(CompletableFuture.failedFuture(new RuntimeException("timeout")));

    coordinator.enqueue("gw-bad", pushOf(201, 1));
    coordinator.enqueue("gw-bad", pushOf(202, 1));
    coordinator.enqueue("gw-bad", pushOf(203, 1));
    assertThat(failures.await(5, TimeUnit.SECONDS)).isTrue();

    // gw-bad 熔断后连续选点均应落在 gw-good
    for (int i = 0; i < 10; i++) {
      final var picked = coordinator.select(300 + i, "order", "<default>");
      assertThat(picked).isPresent();
      assertThat(picked.get().gatewayMemberId()).isEqualTo("gw-good");
    }
    // 刚在 gw-good session=2 失败的 jobKey=999，排除后不应再选回 session=2
    final CountDownLatch deliveredFalse = new CountDownLatch(1);
    coordinator.setFailureHandler((push, err) -> deliveredFalse.countDown());
    when(communication.send(eq(JobStreamSubjects.PUSH), any(), any(), any(), eq(gwGood), any()))
        .thenReturn(CompletableFuture.completedFuture(PushResult.fail("busy")));
    coordinator.enqueue("gw-good", pushOf(999, 2));
    assertThat(deliveredFalse.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(coordinator.select(999, "order", "<default>")).isEmpty();
    // 但其他 jobKey 仍可正常选中 gw-good（单会话 delivered=false 不熔断整网关）
    assertThat(coordinator.select(1000, "order", "<default>")).isPresent();
  }

  @Test
  void announceAvailableCoalescesBurstsWithinWindow() throws Exception {
    final ClusterEventService eventService = mock(ClusterEventService.class);
    for (int i = 0; i < 20; i++) {
      coordinator.announceAvailable("burst", eventService);
    }
    // 窗口内首沿立即发送 1 次
    verify(eventService, times(1)).broadcast(JobStreamSubjects.READY, "burst");
    // 等待尾沿窗口结束，补发 1 次，总计 2 次而非 20 次
    Thread.sleep(100);
    verify(eventService, times(2)).broadcast(JobStreamSubjects.READY, "burst");
  }

  private void awaitUntil(final java.util.function.BooleanSupplier condition)
      throws InterruptedException {
    final long deadline = System.currentTimeMillis() + 5_000;
    while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
      Thread.sleep(5);
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }

  private static StreamPush pushOf(final long jobKey, final long sessionId) {
    final JobRecord record = new JobRecord().setJobId(jobKey).setJobType("order");
    return new StreamPush(sessionId, "w", jobKey, 1, 99_999L, record);
  }
}
