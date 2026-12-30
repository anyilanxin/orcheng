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
package com.anyilanxin.orcheng.actor.runtime.startup;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.ScheduledTimer;
import com.anyilanxin.orcheng.actor.runtime.SchedulerLoggers;
import com.anyilanxin.orcheng.actor.runtime.exception.StartupProcessException;
import com.anyilanxin.orcheng.actor.runtime.exception.StartupProcessShutdownException;
import com.anyilanxin.orcheng.actor.runtime.exception.StartupProcessStepException;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;

/**
 * 顺序启动链 + 逆序关闭；失败聚合 StartupProcessException。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class StartupProcess<CONTEXT> {

  private static final Logger DEFAULT_LOG = SchedulerLoggers.SCHEDULER_LOGGER;
  private static final Duration STEP_STALL_WARN_AFTER = Duration.ofSeconds(30);

  private final Logger logger;
  private final List<StartupStep<CONTEXT>> steps;
  private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
  private final AtomicReference<CompletableActorFuture<Void>> shutdownFuture =
      new AtomicReference<>();

  public StartupProcess(final List<StartupStep<CONTEXT>> steps) {
    this(DEFAULT_LOG, steps);
  }

  public StartupProcess(final Logger logger, final List<? extends StartupStep<CONTEXT>> steps) {
    this.logger = logger;
    this.steps = List.copyOf(steps);
  }

  public ActorFuture<CONTEXT> startup(
      final ConcurrencyControl concurrencyControl, final CONTEXT context) {
    final CompletableActorFuture<CONTEXT> result = new CompletableActorFuture<>();
    proceed(concurrencyControl, context, 0, result);
    return result;
  }

  private void proceed(
      final ConcurrencyControl control,
      final CONTEXT context,
      final int index,
      final CompletableActorFuture<CONTEXT> result) {
    if (shutdownRequested.get()) {
      if (index > 0) {
        // 保留既有语义（shutdown 不等待在途步骤、且不重复调同一段 shutdown），但显式告警以便定位可能的资源泄漏
        final StartupStep<CONTEXT> finishedStep = steps.get(index - 1);
        logger.warn(
            "Startup step {}: {} completed after shutdown was requested; its shutdown may have already run",
            stepLabel(index - 1),
            finishedStep.getName());
      }
      // 与 failWith 同一语义: 逆序关闭已启动步骤（index 为尚未启动的下一步，上限为 steps.size()）再异常完成，否则已启动步骤的资源会泄漏
      final var shutdownError =
          new StartupProcessShutdownException("startup interrupted by shutdown");
      shutdownStarted(control, context, Math.min(index, steps.size()))
          .onComplete(
              (ignored, closeError) -> {
                final var aggregate =
                    new StartupProcessException("startup interrupted by shutdown");
                aggregate.addSuppressed(shutdownError);
                if (closeError != null) {
                  aggregate.addSuppressed(closeError);
                }
                result.completeExceptionally(aggregate);
              },
              Runnable::run);
      return;
    }
    if (index >= steps.size()) {
      logger.info("Startup process completed");
      result.complete(context);
      return;
    }
    final StartupStep<CONTEXT> step = steps.get(index);
    final String stepLabel = stepLabel(index);
    logger.info("Startup step {}: {}", stepLabel, step.getName());
    final ActorFuture<CONTEXT> stepFuture;
    try {
      stepFuture = step.startup(context);
    } catch (final Exception e) {
      failWith(control, context, index, e, result);
      return;
    }
    final ScheduledTimer stallWatch = watchStall(control, step, stepLabel);
    control.runOnCompletion(
        stepFuture,
        (ctx, error) -> {
          cancelWatch(stallWatch);
          if (error != null) {
            logger.info("Startup step {}: {} failed", stepLabel, step.getName(), error);
            failWith(control, context, index, error, result);
          } else {
            logger.info("Startup step {}: {} completed", stepLabel, step.getName());
            proceed(control, ctx, index + 1, result);
          }
        });
  }

  /** 步骤序号标签，形如 {@code 1/3}：当前序号/总步骤数 */
  private String stepLabel(final int index) {
    return (index + 1) + "/" + steps.size();
  }

  /** 步骤停摆自报告: 超时未完成则告警（定位启动链卡点的诊断设施） */
  private ScheduledTimer watchStall(
      final ConcurrencyControl control, final StartupStep<CONTEXT> step, final String stepLabel) {
    try {
      return control.schedule(
          STEP_STALL_WARN_AFTER,
          () ->
              logger.warn(
                  "Startup step {}: {} still running after {}s",
                  stepLabel,
                  step.getName(),
                  STEP_STALL_WARN_AFTER.toSeconds()));
    } catch (final RuntimeException e) {
      // schedule 需 owner 线程; 非常规调用形态下放弃 watchdog
      return null;
    }
  }

  private void cancelWatch(final ScheduledTimer timer) {
    if (timer != null) {
      try {
        timer.cancel();
      } catch (final RuntimeException ignored) {
        // 取消失败只影响一次多余的告警
      }
    }
  }

  private void failWith(
      final ConcurrencyControl control,
      final CONTEXT context,
      final int failedIndex,
      final Throwable error,
      final CompletableActorFuture<CONTEXT> result) {
    final var failedName = steps.get(failedIndex).getName();
    logger.warn(
        "Startup step {} failed with exception, aborting startup process: {}",
        stepLabel(failedIndex),
        failedName,
        error);
    final var stepException = new StartupProcessStepException(failedName, error);
    // 逆序关闭已启动步骤（含失败步自身——其 startup 可能已半启动资源，shutdown 按契约容忍未启动状态）
    shutdownStarted(control, context, failedIndex + 1)
        .onComplete(
            (ignored, closeError) -> {
              final var aggregate = new StartupProcessException("startup process failed");
              aggregate.addSuppressed(stepException);
              if (closeError != null) {
                aggregate.addSuppressed(closeError);
              }
              result.completeExceptionally(aggregate);
            },
            Runnable::run);
  }

  /** 逆序关闭全部步骤（含尚未启动的——步骤的 shutdown 需容忍未启动状态） */
  public ActorFuture<Void> shutdown(final ConcurrencyControl control, final CONTEXT context) {
    shutdownRequested.set(true);
    return shutdownStarted(control, context, steps.size());
  }

  private ActorFuture<Void> shutdownStarted(
      final ConcurrencyControl control, final CONTEXT context, final int upToIndex) {
    final CompletableActorFuture<Void> existing = shutdownFuture.get();
    if (existing != null) {
      return existing;
    }
    final CompletableActorFuture<Void> result = new CompletableActorFuture<>();
    if (!shutdownFuture.compareAndSet(null, result)) {
      return shutdownFuture.get();
    }
    shutdownReverse(control, context, upToIndex - 1, new ArrayList<>(), result);
    return result;
  }

  private void shutdownReverse(
      final ConcurrencyControl control,
      final CONTEXT context,
      final int index,
      final List<Throwable> errors,
      final CompletableActorFuture<Void> result) {
    if (index < 0) {
      if (errors.isEmpty()) {
        result.complete(null);
      } else {
        final var aggregate = new StartupProcessException("shutdown process failed");
        errors.forEach(aggregate::addSuppressed);
        result.completeExceptionally(aggregate);
      }
      return;
    }
    final StartupStep<CONTEXT> step = steps.get(index);
    final String stepLabel = stepLabel(index);
    logger.info("Shutdown step {}: {}", stepLabel, step.getName());
    final ActorFuture<CONTEXT> stepFuture;
    try {
      stepFuture = step.shutdown(context);
    } catch (final Exception e) {
      logger.error("Shutdown step {}: {} failed", stepLabel, step.getName(), e);
      errors.add(e);
      shutdownReverse(control, context, index - 1, errors, result);
      return;
    }
    control.runOnCompletion(
        stepFuture,
        (ctx, error) -> {
          if (error != null) {
            logger.error("Shutdown step {}: {} failed", stepLabel, step.getName(), error);
            errors.add(error);
          }
          shutdownReverse(control, ctx != null ? ctx : context, index - 1, errors, result);
        });
  }

  public List<String> getStepNames() {
    final List<String> names = new ArrayList<>(steps.size());
    steps.forEach(step -> names.add(step.getName()));
    return names;
  }
}
