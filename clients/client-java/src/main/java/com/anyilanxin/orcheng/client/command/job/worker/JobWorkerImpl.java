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

import com.anyilanxin.orcheng.client.ClientLoggers;
import com.anyilanxin.orcheng.client.command.job.ActivatedJob;
import java.io.Closeable;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;

/**
 * The job worker coordinates streaming push and long-polling pull with a unified in-flight budget
 * ({@code remainingJobs + activeStreamJobs}).
 */
public final class JobWorkerImpl implements JobWorker, Closeable {

  public static final String ERROR_MSG =
      "Expected to handle received job with key {}, but the worker reached maximum capacity (maxJobsActive). "
          + "The job activation timed out (controllable by timeout parameter). It will get reactivated shortly. "
          + "If this issue persist, make sure to either scale your workers, threads, increase maxJobsActive or reduce the load you want to work on. ";
  private static final BackoffSupplier DEFAULT_BACKOFF_SUPPLIER =
      JobWorkerBuilderImpl.DEFAULT_BACKOFF_SUPPLIER;
  private static final Logger LOG = ClientLoggers.JOB_WORKER_LOGGER;
  private static final String SUPPLY_RETRY_DELAY_FAILURE_MESSAGE =
      "Expected to supply retry delay, but an exception was thrown. Falling back to default backoff supplier";

  private final int maxJobsActive;
  private final int activationThreshold;
  private final AtomicInteger remainingJobs;
  private final AtomicInteger activeStreamJobs;

  private final Executor executor;
  private final JobRunnableFactory jobHandlerFactory;
  private final long initialPollInterval;
  private final JobStreamer jobStreamer;
  private final BackoffSupplier backoffSupplier;
  private final JobWorkerMetrics metrics;

  private final AtomicBoolean acquiringJobs = new AtomicBoolean(true);
  private final AtomicReference<JobPoller> claimableJobPoller;
  private final AtomicBoolean isPollScheduled = new AtomicBoolean(false);
  private final AtomicReference<ScheduledFuture<?>> scheduledPollFuture = new AtomicReference<>();

  private volatile long pollInterval;
  private final ScheduledExecutorService scheduledExecutorService;
  private final boolean ownsScheduler;

  public JobWorkerImpl(
      final int maxJobsActive,
      final ScheduledExecutorService executor,
      final Duration pollInterval,
      final JobRunnableFactory jobHandlerFactory,
      final JobPoller jobPoller,
      final JobStreamer jobStreamer,
      final BackoffSupplier backoffSupplier,
      final JobWorkerMetrics metrics,
      final Executor jobExecutor) {
    this(
        maxJobsActive,
        executor,
        false,
        pollInterval,
        jobHandlerFactory,
        jobPoller,
        jobStreamer,
        backoffSupplier,
        metrics,
        jobExecutor);
  }

  public JobWorkerImpl(
      final int maxJobsActive,
      final ScheduledExecutorService executor,
      final boolean ownsScheduler,
      final Duration pollInterval,
      final JobRunnableFactory jobHandlerFactory,
      final JobPoller jobPoller,
      final JobStreamer jobStreamer,
      final BackoffSupplier backoffSupplier,
      final JobWorkerMetrics metrics,
      final Executor jobExecutor) {
    this.maxJobsActive = maxJobsActive;
    activationThreshold = Math.round(maxJobsActive * 0.3f);
    remainingJobs = new AtomicInteger(0);
    activeStreamJobs = new AtomicInteger(0);

    this.executor = jobExecutor;
    scheduledExecutorService = executor;
    this.ownsScheduler = ownsScheduler;
    this.jobHandlerFactory = jobHandlerFactory;
    this.jobStreamer = jobStreamer;
    initialPollInterval = pollInterval.toMillis();
    this.backoffSupplier = backoffSupplier;
    this.metrics = metrics;

    claimableJobPoller = new AtomicReference<>(jobPoller);
    this.pollInterval = initialPollInterval;

    openStream();
    schedulePoll();
  }

  private void openStream() {
    jobStreamer.openStreamer(this::handleStreamedJob);
  }

  @Override
  public boolean isOpen() {
    return acquiringJobs.get();
  }

  @Override
  public boolean isClosed() {
    return !isOpen()
        && claimableJobPoller.get() != null
        && remainingJobs.get() <= 0
        && activeStreamJobs.get() <= 0;
  }

  @Override
  public void close() {
    acquiringJobs.set(false);
    final ScheduledFuture<?> pending = scheduledPollFuture.getAndSet(null);
    if (pending != null) {
      pending.cancel(false);
    }
    isPollScheduled.set(false);
    try {
      jobStreamer.close();
    } finally {
      if (ownsScheduler) {
        scheduledExecutorService.shutdown();
      }
    }
  }

  private void schedulePoll() {
    if (!acquiringJobs.get()) {
      return;
    }
    if (isPollScheduled.compareAndSet(false, true)) {
      final ScheduledFuture<?> future =
          scheduledExecutorService.schedule(
              this::onScheduledPoll, pollInterval, TimeUnit.MILLISECONDS);
      scheduledPollFuture.set(future);
      if (!acquiringJobs.get()) {
        future.cancel(false);
      }
    }
  }

  private void onScheduledPoll() {
    scheduledPollFuture.set(null);
    isPollScheduled.set(false);
    if (shouldPoll(totalActiveJobs())) {
      tryPoll();
    }
  }

  private int totalActiveJobs() {
    return remainingJobs.get() + activeStreamJobs.get();
  }

  private boolean shouldPoll(final int totalActive) {
    return acquiringJobs.get() && totalActive <= activationThreshold;
  }

  private void tryPoll() {
    tryClaimJobPoller()
        .ifPresent(
            poller -> {
              try {
                poll(poller);
              } catch (final Exception error) {
                LOG.warn("Unexpected failure to activate jobs", error);
                onPollError(poller, error);
              }
            });
  }

  private Optional<JobPoller> tryClaimJobPoller() {
    return Optional.ofNullable(claimableJobPoller.getAndSet(null));
  }

  private void releaseJobPoller(final JobPoller jobPoller) {
    claimableJobPoller.set(jobPoller);
  }

  private void poll(final JobPoller jobPoller) {
    final int totalActive = totalActiveJobs();
    if (!shouldPoll(totalActive)) {
      LOG.trace("Expected to activate for jobs, but still enough remain. Reschedule poll.");
      releaseJobPoller(jobPoller);
      schedulePoll();
      return;
    }
    final int maxJobsToActivate = maxJobsActive - totalActive;
    if (maxJobsToActivate <= 0) {
      releaseJobPoller(jobPoller);
      schedulePoll();
      return;
    }
    jobPoller.poll(
        maxJobsToActivate,
        this::handleJob,
        activatedJobs -> onPollSuccess(jobPoller, activatedJobs),
        error -> onPollError(jobPoller, error),
        this::isOpen);
  }

  private void onPollSuccess(final JobPoller jobPoller, final int activatedJobs) {
    releaseJobPoller(jobPoller);
    final int actualRemainingJobs = remainingJobs.addAndGet(activatedJobs);

    if (jobStreamer.isOpen() && activatedJobs == 0) {
      backoff(jobPoller);
      LOG.trace("No jobs to activate via polling, will backoff and poll in {}", pollInterval);
    } else {
      pollInterval = initialPollInterval;
      if (shouldPoll(actualRemainingJobs + activeStreamJobs.get())) {
        schedulePoll();
      }
    }
  }

  private void onPollError(final JobPoller jobPoller, final Throwable error) {
    backoff(jobPoller);
    LOG.debug(
        "Failed to activate jobs due to {}, delay retry for {} ms",
        error.getMessage(),
        pollInterval);
  }

  private void backoff(final JobPoller jobPoller) {
    getPollInterval();
    releaseJobPoller(jobPoller);
    if (acquiringJobs.get()) {
      schedulePoll();
    }
  }

  private void getPollInterval() {
    final long prevInterval = pollInterval;
    try {
      pollInterval = backoffSupplier.supplyRetryDelay(prevInterval);
    } catch (final Exception e) {
      LOG.warn(SUPPLY_RETRY_DELAY_FAILURE_MESSAGE, e);
      pollInterval = DEFAULT_BACKOFF_SUPPLIER.supplyRetryDelay(prevInterval);
    }
  }

  private void handleJob(final ActivatedJob job) {
    handleActivatedJob(job, this::handleJobFinished);
  }

  private void handleStreamedJob(final ActivatedJob job, final Runnable flowRelease) {
    activeStreamJobs.incrementAndGet();
    handleActivatedJob(job, () -> handleStreamJobFinished(flowRelease));
  }

  private void handleActivatedJob(final ActivatedJob job, final Runnable finalizer) {
    metrics.jobActivated(1);
    try {
      executor.execute(jobHandlerFactory.create(job, finalizer));
    } catch (final RejectedExecutionException e) {
      metrics.jobHandled(1);
      finalizer.run();

      if (isClosed()) {
        return;
      }

      if (scheduledExecutorService.isShutdown() || scheduledExecutorService.isTerminated()) {
        LOG.warn("Underlying executor was closed before the worker. Closing the worker now.", e);
        close();
        return;
      }

      LOG.warn(ERROR_MSG, job.getKey(), e);
    }
  }

  private void handleJobFinished() {
    final int actualRemainingJobs = remainingJobs.decrementAndGet();
    if (!isPollScheduled.get() && shouldPoll(actualRemainingJobs + activeStreamJobs.get())) {
      tryPoll();
    }
    metrics.jobHandled(1);
  }

  private void handleStreamJobFinished(final Runnable flowRelease) {
    try {
      final int remainingStreamJobs = activeStreamJobs.decrementAndGet();
      if (!isPollScheduled.get() && shouldPoll(remainingJobs.get() + remainingStreamJobs)) {
        tryPoll();
      }
      metrics.jobHandled(1);
    } finally {
      flowRelease.run();
    }
  }
}
