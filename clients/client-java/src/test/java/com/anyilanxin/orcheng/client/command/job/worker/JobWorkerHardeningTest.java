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
package com.anyilanxin.orcheng.client.command.job.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.anyilanxin.orcheng.client.command.job.ActivatedJob;
import io.grpc.Status;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** {@link JobWorkerImpl} 与 {@link JobStreamerImpl} 客户端加固回归测试。 */
class JobWorkerHardeningTest {

  @Test
  void streamedJobsCountTowardCapacityAndBlockIsClosedUntilReleased() throws Exception {
    final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    final AtomicReference<BiConsumer<ActivatedJob, Runnable>> streamConsumer =
        new AtomicReference<>();
    final JobStreamer streamer =
        new JobStreamer() {
          @Override
          public void close() {}

          @Override
          public boolean isOpen() {
            return true;
          }

          @Override
          public void openStreamer(final Consumer<ActivatedJob> jobConsumer) {}

          @Override
          public void openStreamer(final BiConsumer<ActivatedJob, Runnable> jobConsumer) {
            streamConsumer.set(jobConsumer);
          }
        };
    final JobPoller poller = mock(JobPoller.class);
    final CountDownLatch entered = new CountDownLatch(2);
    final CountDownLatch releaseHandler = new CountDownLatch(1);
    final AtomicInteger flowReleases = new AtomicInteger();

    final JobWorkerImpl worker =
        new JobWorkerImpl(
            2,
            scheduler,
            Duration.ofSeconds(10),
            (job, done) ->
                () -> {
                  entered.countDown();
                  try {
                    releaseHandler.await(5, TimeUnit.SECONDS);
                  } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                  } finally {
                    done.run();
                  }
                },
            poller,
            streamer,
            prev -> 50L,
            JobWorkerMetrics.noop(),
            Executors.newFixedThreadPool(2));

    try {
      final ActivatedJob job = mock(ActivatedJob.class);
      streamConsumer.get().accept(job, flowReleases::incrementAndGet);
      streamConsumer.get().accept(job, flowReleases::incrementAndGet);
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

      worker.close();
      // 仍有 2 个流式在途任务未完成，isClosed() 必须为 false
      assertThat(worker.isClosed()).isFalse();
      verify(poller, never()).poll(anyInt(), any(), any(), any(), any());

      releaseHandler.countDown();
      final long deadline = System.currentTimeMillis() + 5_000;
      while (!worker.isClosed() && System.currentTimeMillis() < deadline) {
        Thread.sleep(10);
      }
      assertThat(worker.isClosed()).isTrue();
      assertThat(flowReleases.get()).isEqualTo(2);
    } finally {
      scheduler.shutdownNow();
    }
  }

  @Test
  void rejectedStreamedJobStillReleasesFlowCredit() {
    final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    final AtomicReference<BiConsumer<ActivatedJob, Runnable>> streamConsumer =
        new AtomicReference<>();
    final JobStreamer streamer =
        new JobStreamer() {
          @Override
          public void close() {}

          @Override
          public boolean isOpen() {
            return true;
          }

          @Override
          public void openStreamer(final Consumer<ActivatedJob> jobConsumer) {}

          @Override
          public void openStreamer(final BiConsumer<ActivatedJob, Runnable> jobConsumer) {
            streamConsumer.set(jobConsumer);
          }
        };
    final AtomicBoolean released = new AtomicBoolean();
    final JobWorkerImpl worker =
        new JobWorkerImpl(
            1,
            scheduler,
            Duration.ofSeconds(10),
            (job, done) -> done,
            mock(JobPoller.class),
            streamer,
            prev -> 50L,
            JobWorkerMetrics.noop(),
            r -> {
              throw new java.util.concurrent.RejectedExecutionException("full");
            });
    try {
      streamConsumer.get().accept(mock(ActivatedJob.class), () -> released.set(true));
      assertThat(released.get()).isTrue();
      worker.close();
      assertThat(worker.isClosed()).isTrue();
    } finally {
      scheduler.shutdownNow();
    }
  }

  @Test
  void pollerSkipsConsumerWhenWorkerClosedBeforeResponseArrives() {
    final var jobClient = mock(JobClient.class);
    final var step1 = mock(com.anyilanxin.orcheng.client.command.job.ActivateJobsCommandStep1.class);
    final var step2 =
        mock(
            com.anyilanxin.orcheng.client.command.job.ActivateJobsCommandStep1
                .ActivateJobsCommandStep2.class);
    final var step3 =
        mock(
            com.anyilanxin.orcheng.client.command.job.ActivateJobsCommandStep1
                .ActivateJobsCommandStep3.class);
    final var response =
        mock(com.anyilanxin.orcheng.client.command.job.ActivateJobsResponse.class);
    final var future =
        new com.anyilanxin.orcheng.client.command.OrchengClientFutureImpl<
            com.anyilanxin.orcheng.client.command.job.ActivateJobsResponse, Void>();

    org.mockito.Mockito.when(jobClient.newActivateJobsCommand()).thenReturn(step1);
    org.mockito.Mockito.when(step1.jobType("t")).thenReturn(step2);
    org.mockito.Mockito.when(step2.maxJobsToActivate(1)).thenReturn(step3);
    org.mockito.Mockito.when(step3.timeout(any())).thenReturn(step3);
    org.mockito.Mockito.when(step3.workerName("w")).thenReturn(step3);
    org.mockito.Mockito.when(step3.tenantIds(any(java.util.List.class))).thenReturn(step3);
    org.mockito.Mockito.when(step3.requestTimeout(any())).thenReturn(step3);
    org.mockito.Mockito.when(step3.send()).thenReturn(future);
    org.mockito.Mockito.when(response.getJobs())
        .thenReturn(java.util.List.of(mock(ActivatedJob.class)));

    final var poller =
        new JobPollerImpl(
            jobClient,
            Duration.ofSeconds(5),
            "t",
            "w",
            Duration.ofSeconds(30),
            null,
            java.util.List.of("<default>"),
            1);
    final AtomicBoolean open = new AtomicBoolean(true);
    final AtomicInteger consumed = new AtomicInteger();
    poller.poll(1, j -> consumed.incrementAndGet(), n -> {}, e -> {}, open::get);

    open.set(false);
    future.complete(response);
    assertThat(consumed.get()).isZero();
  }
}
