/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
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
package com.anyilanxin.connector.runtime;

import com.anyilanxin.connector.runtime.instances.InstanceForwardingConfiguration;
import com.anyilanxin.connector.runtime.outbound.OutboundConnectorRuntimeConfiguration;
import com.anyilanxin.orcheng.client.spring.configuration.ExecutorServiceConfiguration;
import com.anyilanxin.orcheng.client.spring.configuration.OrchengAutoConfiguration;
import com.anyilanxin.orcheng.client.spring.jobhandling.OrchengClientExecutorService;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

@AutoConfiguration
@AutoConfigureBefore({OrchengAutoConfiguration.class, ExecutorServiceConfiguration.class})
@Import({OutboundConnectorRuntimeConfiguration.class, InstanceForwardingConfiguration.class})
@EnableScheduling
public class OutboundConnectorsAutoConfiguration {

  @Bean(name = {"connectorOrchengClientExecutorService", "clientExecutorService"})
  @ConditionalOnMissingBean
  @ConditionalOnProperty(
      name = "orcheng.connector.virtual-threads.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public OrchengClientExecutorService connectorOrchengClientExecutorService() {
    // 分离单线程定时调度器与虚拟线程执行器，避免 newSingleThreadScheduledExecutor 将并发度锁死为 1（ENG-P1-71）
    final ThreadFactory schedulerFactory =
        Thread.ofPlatform().daemon(true).name("connector-scheduler-", 0).factory();
    final ScheduledExecutorService scheduler =
        Executors.newSingleThreadScheduledExecutor(schedulerFactory);
    final ThreadFactory workerFactory =
        Thread.ofVirtual().name("job-worker-virtual-", 0).factory();
    final ExecutorService virtualWorkers = Executors.newThreadPerTaskExecutor(workerFactory);
    return new OrchengClientExecutorService(
        new VirtualDispatchScheduledExecutorService(scheduler, virtualWorkers), true);
  }

  private static final class VirtualDispatchScheduledExecutorService
      implements ScheduledExecutorService {
    private final ScheduledExecutorService scheduler;
    private final ExecutorService workers;

    private VirtualDispatchScheduledExecutorService(
        final ScheduledExecutorService scheduler, final ExecutorService workers) {
      this.scheduler = scheduler;
      this.workers = workers;
    }

    @Override
    public ScheduledFuture<?> schedule(
        final Runnable command, final long delay, final TimeUnit unit) {
      return scheduler.schedule(() -> workers.execute(command), delay, unit);
    }

    @Override
    public <V> ScheduledFuture<V> schedule(
        final Callable<V> callable, final long delay, final TimeUnit unit) {
      return scheduler.schedule(() -> workers.submit(callable).get(), delay, unit);
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(
        final Runnable command,
        final long initialDelay,
        final long period,
        final TimeUnit unit) {
      return scheduler.scheduleAtFixedRate(
          () -> workers.execute(command), initialDelay, period, unit);
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(
        final Runnable command,
        final long initialDelay,
        final long delay,
        final TimeUnit unit) {
      return scheduler.scheduleWithFixedDelay(
          () -> workers.execute(command), initialDelay, delay, unit);
    }

    @Override
    public void shutdown() {
      scheduler.shutdown();
      workers.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
      final List<Runnable> remaining = scheduler.shutdownNow();
      workers.shutdownNow();
      return remaining;
    }

    @Override
    public boolean isShutdown() {
      return scheduler.isShutdown();
    }

    @Override
    public boolean isTerminated() {
      return scheduler.isTerminated() && workers.isTerminated();
    }

    @Override
    public boolean awaitTermination(final long timeout, final TimeUnit unit)
        throws InterruptedException {
      final long deadline = System.nanoTime() + unit.toNanos(timeout);
      if (!scheduler.awaitTermination(timeout, unit)) {
        return false;
      }
      final long remaining = Math.max(0L, deadline - System.nanoTime());
      return workers.awaitTermination(remaining, TimeUnit.NANOSECONDS);
    }

    @Override
    public <T> Future<T> submit(final Callable<T> task) {
      return workers.submit(task);
    }

    @Override
    public <T> Future<T> submit(final Runnable task, final T result) {
      return workers.submit(task, result);
    }

    @Override
    public Future<?> submit(final Runnable task) {
      return workers.submit(task);
    }

    @Override
    public <T> List<Future<T>> invokeAll(final Collection<? extends Callable<T>> tasks)
        throws InterruptedException {
      return workers.invokeAll(tasks);
    }

    @Override
    public <T> List<Future<T>> invokeAll(
        final Collection<? extends Callable<T>> tasks, final long timeout, final TimeUnit unit)
        throws InterruptedException {
      return workers.invokeAll(tasks, timeout, unit);
    }

    @Override
    public <T> T invokeAny(final Collection<? extends Callable<T>> tasks)
        throws java.util.concurrent.ExecutionException, InterruptedException {
      return workers.invokeAny(tasks);
    }

    @Override
    public <T> T invokeAny(
        final Collection<? extends Callable<T>> tasks, final long timeout, final TimeUnit unit)
        throws java.util.concurrent.ExecutionException,
            InterruptedException,
            java.util.concurrent.TimeoutException {
      return workers.invokeAny(tasks, timeout, unit);
    }

    @Override
    public void execute(final Runnable command) {
      workers.execute(command);
    }
  }
}
