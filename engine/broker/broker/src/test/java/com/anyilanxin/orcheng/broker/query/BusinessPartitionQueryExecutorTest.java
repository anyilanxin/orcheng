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
package com.anyilanxin.orcheng.broker.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.broker.business.ClusterBusinessService;
import com.anyilanxin.orcheng.broker.business.raft.BusinessPartitionService;
import com.anyilanxin.orcheng.broker.business.raft.BusinessPartitionStartupContext;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.BusinessTransitionContent;
import com.anyilanxin.orcheng.cluster.business.step.transition.PartitionTransition;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * R2-P0-05：{@link BusinessPartitionQueryExecutor} 分区排空屏障与停机关闭测试。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class BusinessPartitionQueryExecutorTest {

  @SuppressWarnings("unchecked")
  @Test
  void drainAndInvalidateWaitsForInFlightQueryAndCloseShutsDownExecutor() throws Exception {
    final ClusterBusinessService businessService = mock(ClusterBusinessService.class);
    final BusinessPartitionService partitionService = mock(BusinessPartitionService.class);
    final BusinessPartitionStartupContext startupContext =
        mock(BusinessPartitionStartupContext.class);
    final PartitionTransition<BusinessTransitionContent> transition =
        mock(PartitionTransition.class);
    final BusinessTransitionContent content = mock(BusinessTransitionContent.class);
    final RocksdbBusinessRepositoryFactory factory = mock(RocksdbBusinessRepositoryFactory.class);
    final BusinessRepository repository = mock(BusinessRepository.class);

    final AtomicReference<RocksdbBusinessRepositoryFactory> liveFactory =
        new AtomicReference<>(factory);
    when(businessService.getRaftPartition(1)).thenReturn(partitionService);
    when(partitionService.context()).thenReturn(startupContext);
    when(startupContext.getPartitionTransition()).thenReturn(transition);
    when(transition.content()).thenReturn(content);
    when(content.getRepositoryFactory()).thenAnswer(inv -> liveFactory.get());
    when(factory.create()).thenReturn(repository);

    final BusinessPartitionQueryExecutor executor =
        new BusinessPartitionQueryExecutor(businessService);
    try {
      final CountDownLatch queryEntered = new CountDownLatch(1);
      final CountDownLatch allowQueryExit = new CountDownLatch(1);
      final AtomicBoolean drainCompleted = new AtomicBoolean(false);

      final CompletableFuture<String> inFlight =
          executor.onPartition(
              1,
              repo -> {
                queryEntered.countDown();
                try {
                  allowQueryExit.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
                return "ok";
              });

      assertThat(queryEntered.await(5, TimeUnit.SECONDS)).isTrue();

      // 模拟 onInactive：先置空工厂引用，再排空分区池；在途查询未结束前 drain 必须阻塞
      liveFactory.set(null);
      final Thread drainThread =
          new Thread(
              () -> {
                executor.drainAndInvalidatePartition(1);
                drainCompleted.set(true);
              });
      drainThread.start();

      Thread.sleep(50);
      assertThat(drainCompleted.get()).isFalse();

      allowQueryExit.countDown();
      assertThat(inFlight.get(5, TimeUnit.SECONDS)).isEqualTo("ok");
      drainThread.join(5000);
      assertThat(drainCompleted.get()).isTrue();

      // 工厂已置空：后续查询必须异常失败，绝不复用旧工厂
      final CompletableFuture<String> afterDrain = executor.onPartition(1, repo -> "unexpected");
      assertThatThrownBy(() -> afterDrain.get(5, TimeUnit.SECONDS))
          .isInstanceOf(ExecutionException.class)
          .hasCauseInstanceOf(IllegalStateException.class);
    } finally {
      executor.close();
    }

    assertThat(executor.isExecutorShutdown()).isTrue();
    assertThatThrownBy(() -> executor.onPartition(1, repo -> "after-close"))
        .isInstanceOf(IllegalStateException.class);
  }
}
