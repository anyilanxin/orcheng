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
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel;

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.CommandBatch;
import com.anyilanxin.orcheng.actor.scheduling.CommandCollector;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerCheckerAware;
import com.anyilanxin.orcheng.actor.scheduling.SchedulerContext;
import com.anyilanxin.orcheng.actor.scheduling.TimerJob;
import com.anyilanxin.orcheng.actor.scheduling.TimerScheduler;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 1 分区 Leader 启动稳态对账器（仅分区 1 挂载）： 全部状态读写、RocksDB 读取与定时器生命周期均经 {@code actorExecutor} 单线程封闭于引擎 actor
 * 线程，彻底消除外部 RPC 回调跨线程并发访问仓库及关库 use-after-close 竞态。
 *
 * <p>仅当调度中心 {@code stable == true}（无在途初始化/扩缩容计划）时计算差异，缺口发 {@code PARTITION_REGISTER}、多余发 {@code
 * PARTITION_REMOVE}；必须等待全部写入 Future 成功后才置 {@code reconciled = true} 并停止本任期定时器，任一失败保持未收敛由 2s 周期重试。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionRegistryReconciler implements SchedulerCheckerAware<ValueLifeCycle> {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionRegistryReconciler.class);
  public static final Duration RECONCILE_INTERVAL = Duration.ofSeconds(2);

  private final Supplier<List<Integer>> managedPartitionIdsSupplier;
  private final Supplier<List<Integer>> allRecordedPartitionIdsSupplier;
  private final Supplier<DispatchPartitionRegistryClient> clientSupplier;
  private final Consumer<Runnable> actorExecutor;
  private final Function<List<Integer>, ActorFuture<Void>> registerAction;
  private final IntFunction<ActorFuture<Void>> removeAction;

  private volatile boolean running;
  private volatile boolean paused;
  private volatile boolean reconciled;
  private final AtomicBoolean queryInFlight = new AtomicBoolean(false);
  private volatile TimerScheduler.TimerHandle timerHandle;
  private volatile SchedulerContext<ValueLifeCycle> schedulerContext;

  public PartitionRegistryReconciler(
      final Supplier<List<Integer>> managedPartitionIdsSupplier,
      final Supplier<DispatchPartitionRegistryClient> clientSupplier,
      final Consumer<Runnable> actorExecutor,
      final Function<List<Integer>, ActorFuture<Void>> registerAction,
      final IntFunction<ActorFuture<Void>> removeAction) {
    this(
        managedPartitionIdsSupplier,
        managedPartitionIdsSupplier,
        clientSupplier,
        actorExecutor,
        registerAction,
        removeAction);
  }

  public PartitionRegistryReconciler(
      final Supplier<List<Integer>> managedPartitionIdsSupplier,
      final Supplier<List<Integer>> allRecordedPartitionIdsSupplier,
      final Supplier<DispatchPartitionRegistryClient> clientSupplier,
      final Consumer<Runnable> actorExecutor,
      final Function<List<Integer>, ActorFuture<Void>> registerAction,
      final IntFunction<ActorFuture<Void>> removeAction) {
    this.managedPartitionIdsSupplier = managedPartitionIdsSupplier;
    this.allRecordedPartitionIdsSupplier =
        allRecordedPartitionIdsSupplier == null
            ? managedPartitionIdsSupplier
            : allRecordedPartitionIdsSupplier;
    this.clientSupplier = clientSupplier;
    this.actorExecutor = actorExecutor;
    this.registerAction = registerAction;
    this.removeAction = removeAction;
  }

  @Override
  public void onRecovered(final SchedulerContext<ValueLifeCycle> context) {
    schedulerContext = context;
    if (clientSupplier.get() == null) {
      LOG.debug("DispatchPartitionRegistryClient not wired; skipping partition registry reconcile");
      stop();
      return;
    }
    reconciled = false;
    running = true;
    // 先挂好周期定时器再触发首次异步对账，消除异步回调早于赋值调用 stop() 导致漏取消句柄的竞态
    timerHandle = context.scheduler().scheduleEvery(RECONCILE_INTERVAL, new ReconcileJob());
    actorExecutor.accept(this::reconcileOnce);
  }

  @Override
  public void onClose() {
    stop();
  }

  @Override
  public void onFailed() {
    stop();
  }

  @Override
  public void onPaused() {
    paused = true;
    stop();
  }

  @Override
  public void onResumed() {
    paused = false;
    final SchedulerContext<ValueLifeCycle> context = schedulerContext;
    if (context != null && !reconciled) {
      stop();
      onRecovered(context);
    }
  }

  @Override
  public void rearm() {
    final SchedulerContext<ValueLifeCycle> context = schedulerContext;
    if (!paused && context != null && !reconciled) {
      stop();
      onRecovered(context);
    }
  }

  public void stop() {
    running = false;
    final TimerScheduler.TimerHandle handle = timerHandle;
    if (handle != null) {
      handle.cancel();
      timerHandle = null;
    }
  }

  boolean isReconciled() {
    return reconciled;
  }

  void reconcileOnce() {
    if (!running || reconciled) {
      return;
    }
    final DispatchPartitionRegistryClient client = clientSupplier.get();
    if (client == null) {
      stop();
      return;
    }
    if (!queryInFlight.compareAndSet(false, true)) {
      return;
    }
    try {
      client
          .queryBusinessPartitions()
          .whenComplete(
              (snapshot, error) ->
                  // 严禁在外部 RPC 回调线程触碰 RocksDB 或可变字段，一律切回引擎 actor 线程串行处理
                  actorExecutor.accept(() -> onQueryCompleted(snapshot, error)));
    } catch (final Exception e) {
      queryInFlight.set(false);
      LOG.warn("Exception while invoking DispatchPartitionRegistryClient; will retry", e);
    }
  }

  private void onQueryCompleted(
      final DispatchPartitionRegistryClient.DispatchPartitionSnapshot snapshot,
      final Throwable error) {
    if (error != null || snapshot == null) {
      queryInFlight.set(false);
      LOG.warn(
          "Failed to query authoritative business partitions for reconcile; will retry", error);
      return;
    }
    if (!running || reconciled) {
      queryInFlight.set(false);
      return;
    }
    if (!snapshot.stable()) {
      queryInFlight.set(false);
      LOG.debug("Dispatch center topology not stable yet; skipping reconcile until settled");
      return;
    }
    applyDiff(snapshot.businessPartitionIds());
  }

  private void applyDiff(final Set<Integer> authoritativeRaw) {
    final Set<Integer> authoritative = new TreeSet<>();
    if (authoritativeRaw != null) {
      for (final Integer id : authoritativeRaw) {
        if (id != null && id > 0 && id != Protocol.DEPLOYMENT_PARTITION) {
          authoritative.add(id);
        }
      }
    }
    final List<Integer> currentManaged = managedPartitionIdsSupplier.get();
    final Set<Integer> activeLocal =
        new TreeSet<>(currentManaged == null ? List.of() : currentManaged);
    activeLocal.remove(Protocol.DEPLOYMENT_PARTITION);

    final List<Integer> allRecorded = allRecordedPartitionIdsSupplier.get();
    final Set<Integer> allLocal = new TreeSet<>(allRecorded == null ? List.of() : allRecorded);
    allLocal.addAll(activeLocal);
    allLocal.remove(Protocol.DEPLOYMENT_PARTITION);

    // 权威名单中尚未转正的（含卡在 awaitingScaleUp 态的）走正式补登；
    // 台账中不在权威名单内的（含扩容失败/取消遗留的孤儿预登记行）走 REMOVE 清理并释放 GC 钉子
    final List<Integer> missing = new ArrayList<>();
    for (final Integer id : authoritative) {
      if (!activeLocal.contains(id)) {
        missing.add(id);
      }
    }
    final List<Integer> extra = new ArrayList<>();
    for (final Integer id : allLocal) {
      if (!authoritative.contains(id)) {
        extra.add(id);
      }
    }

    if (missing.isEmpty() && extra.isEmpty()) {
      LOG.info(
          "Authoritative partition registry already converged on partition 1: {}", authoritative);
      reconciled = true;
      stop();
      queryInFlight.set(false);
      return;
    }

    LOG.info(
        "Reconciling partition 1 registry against dispatch center: missing={}, extra={}",
        missing,
        extra);
    final List<ActorFuture<Void>> futures = new ArrayList<>();
    if (!missing.isEmpty()) {
      futures.add(registerAction.apply(missing));
    }
    for (final Integer removedId : extra) {
      futures.add(removeAction.apply(removedId));
    }
    if (futures.isEmpty()) {
      reconciled = true;
      stop();
      queryInFlight.set(false);
      return;
    }

    // 保持 queryInFlight 占位，等待全部写入 Future 终态后汇总：全成功才停表，任一失败保持未收敛重试
    final AtomicInteger remaining = new AtomicInteger(futures.size());
    final AtomicBoolean anyFailed = new AtomicBoolean(false);
    for (final ActorFuture<Void> future : futures) {
      future.onComplete(
          (_, err) ->
              actorExecutor.accept(
                  () -> {
                    if (err != null) {
                      anyFailed.set(true);
                      LOG.warn(
                          "Partition registry reconcile command failed; will retry on next cycle",
                          err);
                    }
                    if (remaining.decrementAndGet() == 0) {
                      if (!anyFailed.get()) {
                        LOG.info(
                            "Authoritative partition registry reconcile commands committed on"
                                + " partition 1");
                        reconciled = true;
                        stop();
                      }
                      queryInFlight.set(false);
                    }
                  }));
    }
  }

  private final class ReconcileJob implements TimerJob<ValueLifeCycle> {
    @Override
    public CommandBatch run(final CommandCollector<ValueLifeCycle> output) {
      if (!running || reconciled) {
        actorExecutor.accept(PartitionRegistryReconciler.this::stop);
        return output.build();
      }
      actorExecutor.accept(PartitionRegistryReconciler.this::reconcileOnce);
      return output.build();
    }
  }
}
