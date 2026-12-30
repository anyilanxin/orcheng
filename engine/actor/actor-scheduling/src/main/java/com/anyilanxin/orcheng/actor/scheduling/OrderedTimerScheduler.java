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
package com.anyilanxin.orcheng.actor.scheduling;

import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.ScheduledTimer;
import com.anyilanxin.orcheng.actor.runtime.clock.ActorClock;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.runtime.retry.AbortableRetryStrategy;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.eventlog.serialize.BatchFrame;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.time.InstantSource;
import java.util.PriorityQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.agrona.LangUtil;
import org.slf4j.Logger;

/**
 * 绑定到 actor 的有序、单属主 {@link TimerScheduler}。
 *
 * <p>已调度的工作进入所属 actor 持有的按截止时间排序的队列。截止时间到达后，任务在该 actor 上执行，其产出的命令被暂存、提交到待发命令注册表，随后以可中止重试写入事件日志。
 * 所有环节都在所属 actor 上运行，以此保证顺序与单线程执行。不保证顺序的异步调度由实现 {@link AsyncTimerScheduler} 的 {@link
 * AsyncTimerRouter} 提供。
 *
 * @param <L> 命令生命周期类型（在途去重的命名空间）
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class OrderedTimerScheduler<L> implements TimerScheduler<L>, AutoCloseable {

  private static final int PENDING_ADMIT = 0;
  private static final int ENQUEUED = 1;
  private static final int CANCELLED_BEFORE_ADMIT = 2;
  private static final int DONE_OR_CANCELLED = 3;
  private static final VarHandle ENTRY_ADMIT_STATE;

  static {
    try {
      ENTRY_ADMIT_STATE =
          MethodHandles.lookup()
              .findVarHandle(OrderedTimerScheduler.Entry.class, "admitState", int.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Logger log;

  private final Supplier<ExecutionPhase> phaseSupplier;
  private final BooleanSupplier abortCondition;
  private final Supplier<EventLogWriter> writerSupplier;
  private final PendingCommandRegistry.Stageable<L> registry;
  private final CommandEnvelopeFactory<L> envelopeFactory;
  private final InstantSource clock;
  private final Duration scanInterval;
  private final TimerMetrics metrics;

  private final PriorityQueue<Entry> queue = new PriorityQueue<>();
  private final AtomicLong nextSequence = new AtomicLong();
  private int cancelledCount;
  private static final int COMPACT_THRESHOLD = 1024;
  private static final long MAX_HEAD_WAKE_DELAY_MILLIS = TimeUnit.HOURS.toMillis(1);
  private static final long PHANTOM_STALENESS_MILLIS = TimeUnit.MILLISECONDS.toMillis(500);
  private static final long PERMANENT_ERROR_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);
  private long lastPermanentErrorLogNanos;
  private boolean hasLoggedPermanentError;

  private volatile ActorControl carrier;
  private volatile EventLogWriter writer;
  private volatile AbortableRetryStrategy retry;
  private ScheduledTimer scanTimer;

  /** 为队首条目补的一次性唤醒及其对应的队首（只在所属 actor 线程上读写）；被更早的队首取代时取消旧唤醒 */
  private ScheduledTimer headWake;

  private Entry wakeArmedFor;
  // 缓存方法引用，避免每次 ensureHeadWake 重设队首唤醒时重复分配
  private final Runnable headWakeAction = this::headWake;

  private final CommandBatch.CapacityProbe capacityProbe =
      (count, bytes) -> canAppendScheduledBatch(writer, count, bytes);

  /** 首条交给真实组帧仲裁，避免保守上界把实际可写记录挡成永久空扫；后续条目按完整帧上界预审。 */
  static boolean canAppendScheduledBatch(
      final EventLogWriter writer, final int entryCount, final int payloadBytes) {
    if (writer == null) {
      return false;
    }
    return entryCount == 1
        || writer.canAppend(
            WriteContext.SCHEDULED,
            entryCount,
            BatchFrame.maximumSerializedLength(entryCount, payloadBytes));
  }

  OrderedTimerScheduler(
      final Supplier<ExecutionPhase> phaseSupplier,
      final BooleanSupplier abortCondition,
      final Supplier<EventLogWriter> writerSupplier,
      final PendingCommandRegistry.Stageable<L> registry,
      final CommandEnvelopeFactory<L> envelopeFactory,
      final InstantSource clock,
      final Duration scanInterval,
      final TimerMetrics metrics,
      final Logger logger) {
    this.phaseSupplier = phaseSupplier;
    this.abortCondition = abortCondition;
    this.writerSupplier = writerSupplier;
    this.registry = registry;
    this.envelopeFactory = envelopeFactory;
    this.clock = clock;
    this.scanInterval = scanInterval;
    this.metrics = metrics;
    this.log = logger;
  }

  /**
   * 将本调度器绑定到给定 actor，解析其日志写入器并启动周期性扫描循环。
   *
   * @param control 本调度器要绑定的 actor 控制器
   * @throws IllegalStateException 调度器已绑定时抛出
   */
  private final java.util.List<SingleSlotEntry> singleSlots =
      new java.util.concurrent.CopyOnWriteArrayList<>();

  public void attach(final ActorControl control) {
    if (carrier != null) {
      throw new IllegalStateException("Timer scheduler is already attached");
    }
    carrier = control;
    writer = writerSupplier.get();
    retry = new AbortableRetryStrategy(control);
    scanTimer = control.runAtFixedRate(scanInterval, this::drainDue);
    // 重新绑定前留在队列里的条目：旧载体上的唤醒已失效，按新载体补齐
    headWake = null;
    wakeArmedFor = null;
    for (final SingleSlotEntry slot : singleSlots) {
      if (!slot.slotClosed && slot.desiredDeadline.get() != Long.MAX_VALUE) {
        slot.requestSync();
      }
    }
    ensureHeadWake();
  }

  /** 解绑本调度器，取消扫描循环并释放其 actor 绑定。 */
  public void detach() {
    if (scanTimer != null) {
      scanTimer.cancel();
      scanTimer = null;
    }
    if (headWake != null) {
      headWake.cancel();
      headWake = null;
    }
    wakeArmedFor = null;
    carrier = null;
    writer = null;
    retry = null;
  }

  @Override
  public void close() {
    final ActorControl current = carrier;
    if (current != null && !current.isCalledFromWithinActor()) {
      if (!current.isClosing()) {
        try {
          // queue 仅属主 actor 线程可变：跨线程 close 投递到外部队列尾部，保证先前入队的 admit 完成后再串行清理
          // 使用 get() 而非 join()：join() 经 LangUtil 隐式抛出受检 ExecutionException，会被
          // catch(RuntimeException) 漏捕
          current.runBehind(this::closeOnOwner).get(5, TimeUnit.SECONDS);
          return;
        } catch (final ExecutionException | TimeoutException | RuntimeException e) {
          if (!current.isClosing()) {
            LangUtil.rethrowUnchecked(e);
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
      if (!current.isClosed()) {
        // 并发进入 CLOSE_REQUESTED/CLOSING：等 actor 终态后再幂等清理，避免 runBehind 被拒跳过清理
        current.close().join(5, TimeUnit.SECONDS);
      }
    }
    closeOnOwner();
  }

  private void closeOnOwner() {
    detach();
    Entry entry;
    while ((entry = queue.poll()) != null) {
      if (entry.live && entry.enqueued) {
        entry.live = false;
        metrics.onDequeue();
      }
    }
    cancelledCount = 0;
    singleSlots.clear();
  }

  @Override
  public TimerHandle scheduleAfter(final Duration delay, final Runnable action) {
    return scheduleAt(clock.millis() + delay.toMillis(), action);
  }

  @Override
  public TimerHandle scheduleAfter(final Duration delay, final TimerJob<L> job) {
    return scheduleAt(clock.millis() + delay.toMillis(), job);
  }

  @Override
  public TimerHandle scheduleAt(final long epochMilli, final Runnable action) {
    final ActorControl current = carrier;
    if (current == null) {
      log.warn(
          "Ignoring timer scheduling request because the ordered timer scheduler is not attached yet");
      return () -> {};
    }
    final Entry entry = new Entry(epochMilli, nextSequence.getAndIncrement(), action, null, null);
    if (current.isCalledFromWithinActor()) {
      entry.admit();
    } else {
      current.runVoid(entry::admit);
    }
    return entry;
  }

  @Override
  public TimerHandle scheduleAt(final long epochMilli, final TimerJob<L> job) {
    final ActorControl current = carrier;
    if (current == null) {
      log.warn(
          "Ignoring timer scheduling request because the ordered timer scheduler is not attached yet");
      return () -> {};
    }
    final Entry entry = new Entry(epochMilli, nextSequence.getAndIncrement(), null, job, null);
    if (current.isCalledFromWithinActor()) {
      entry.admit();
    } else {
      current.runVoid(entry::admit);
    }
    return entry;
  }

  private TimerHandle scheduleAfter(
      final Duration delay, final TimerJob<L> job, final Runnable onAbort) {
    final ActorControl current = carrier;
    if (current == null) {
      log.warn(
          "Ignoring timer scheduling request because the ordered timer scheduler is not attached yet");
      return () -> {};
    }
    final Entry entry =
        new Entry(
            clock.millis() + delay.toMillis(), nextSequence.getAndIncrement(), null, job, onAbort);
    if (current.isCalledFromWithinActor()) {
      entry.admit();
    } else {
      current.runVoid(entry::admit);
    }
    return entry;
  }

  @Override
  public TimerHandle scheduleEvery(final Duration period, final TimerJob<L> job) {
    return new PeriodicSchedule(period, job).arm();
  }

  @Override
  public RetargetableTimerHandle createRetargetable(
      final TimerJob<L> job, final long minGranularityMillis) {
    final SingleSlotEntry entry = new SingleSlotEntry(job, minGranularityMillis);
    singleSlots.add(entry);
    return entry;
  }

  private void execute(final TimerJob<L> job) {
    final PendingCommandRegistry.Staging<L> staged = registry.stage();
    final BufferedCommandCollector<L> collector =
        new BufferedCommandCollector<>(envelopeFactory, capacityProbe, staged);

    final CommandBatch batch;
    try {
      batch = job.run(collector);
    } catch (final RuntimeException e) {
      staged.rollback();
      log.warn("Timer job execution failed; staged commands were rolled back", e);
      return;
    } catch (final Error e) {
      staged.rollback();
      throw e;
    }

    staged.commit();

    if (batch.isEmpty()) {
      return;
    }

    final Runnable rollbackCallback = collector.rollbackCallback();
    final EventLogWriter currentWriter = writer;
    final AbortableRetryStrategy currentRetry = retry;
    if (currentWriter == null || currentRetry == null) {
      staged.rollback();
      if (rollbackCallback != null) {
        rollbackCallback.run();
      }
      return;
    }

    // 首拍同步直写快路径：常态无背压直接完成，免去 AbortableRetryStrategy 的两次 Future、多层 lambda 与一次 fastLane 跳步
    final boolean firstAttemptOk;
    try {
      firstAttemptOk =
          isAppendSuccessful(currentWriter.tryAppend(WriteContext.SCHEDULED, batch.entries()));
    } catch (final RuntimeException error) {
      staged.rollback();
      if (rollbackCallback != null) {
        rollbackCallback.run();
      }
      logAppendFailure(batch.entries().size(), error);
      return;
    } catch (final Error error) {
      staged.rollback();
      if (rollbackCallback != null) {
        rollbackCallback.run();
      }
      throw error;
    }
    if (firstAttemptOk) {
      return;
    }
    if (abortCondition.getAsBoolean()) {
      staged.rollback();
      if (rollbackCallback != null) {
        rollbackCallback.run();
      }
      logAppendFailure(batch.entries().size(), null);
      return;
    }

    currentRetry
        .runWithRetry(
            () ->
                isAppendSuccessful(
                    currentWriter.tryAppend(WriteContext.SCHEDULED, batch.entries())),
            abortCondition)
        .onComplete(
            (result, error) -> {
              if (error != null || !Boolean.TRUE.equals(result)) {
                staged.rollback();
                if (rollbackCallback != null) {
                  rollbackCallback.run();
                }
                logAppendFailure(batch.entries().size(), error);
              }
            },
            CompletableActorFuture.INLINE_EXECUTOR);
  }

  private void logAppendFailure(final int entryCount, final Throwable error) {
    if (entryCount == 1 && error instanceof IllegalArgumentException) {
      // 单条超限/非法记录会导致周期确认扫描反复命中：限速打印，避免日志风暴
      final long now = System.nanoTime();
      if (!hasLoggedPermanentError
          || now - lastPermanentErrorLogNanos >= PERMANENT_ERROR_LOG_INTERVAL_NANOS) {
        hasLoggedPermanentError = true;
        lastPermanentErrorLogNanos = now;
        log.warn(
            "Single scheduled command batch is permanently invalid and was rolled back (rate-limited)",
            error);
      }
      return;
    }
    log.warn("Failed to append scheduled command batch; staged commands were rolled back", error);
  }

  /** 判定 append 是否成功；仅暂时性拒绝进入重试。确定性非法批次或已关闭写入器直接抛出，使重试 future 异常完成并触发 staging 回滚。 */
  static boolean isAppendSuccessful(final AppendResult result) {
    if (result instanceof final AppendResult.Rejected rejected) {
      if (rejected.reason() == AppendResult.RejectionReason.INVALID_ARGUMENT) {
        throw new IllegalArgumentException(
            "Scheduled command batch is permanently invalid: " + result);
      }
      if (rejected.reason() == AppendResult.RejectionReason.CLOSED) {
        throw new IllegalStateException(
            "Scheduled command batch cannot be appended because event log is closed: " + result);
      }
    }
    return result instanceof AppendResult.Appended;
  }

  private void drainDue() {
    final ActorControl current = carrier;
    if (current == null) {
      return;
    }
    final long now = clock.millis();
    Entry singleDue = null;
    boolean multiDue = false;
    Entry entry;
    while ((entry = queue.peek()) != null && entry.deadline <= now) {
      queue.poll();
      if (!entry.live) {
        cancelledCount--;
        continue;
      }
      entry.live = false;
      entry.enqueued = false;
      entry.onDequeued();
      metrics.onDequeue();
      if (singleDue == null && !multiDue) {
        singleDue = entry;
      } else {
        if (!multiDue) {
          multiDue = true;
          current.runVoid(singleDue);
          singleDue = null;
        }
        current.runVoid(entry);
      }
    }
    ensureHeadWake();
    // 常态单到期条目直接在本回调内执行，减少一次邮箱往返；多到期条目仍经 runVoid 交错公平调度
    if (singleDue != null) {
      singleDue.run();
    }
  }

  /**
   * 保证队首条目到点即被执行：周期扫描的节拍与队首截止时间不对齐，只靠它远期条目要等到下一次扫描（最多晚一个扫描间隔）。 队首变化时补一次到点的一次性
   * drain；周期扫描只保留为时钟调整等情形的兜底校准。
   */
  private void ensureHeadWake() {
    while (!queue.isEmpty() && !queue.peek().live) {
      queue.poll();
      cancelledCount--;
    }
    final Entry head = queue.peek();
    final ActorControl current = carrier;
    if (head == null || current == null) {
      if (headWake != null) {
        headWake.cancel();
        headWake = null;
      }
      wakeArmedFor = null;
      return;
    }
    if (head == wakeArmedFor) {
      return;
    }
    if (headWake != null) {
      headWake.cancel();
    }
    wakeArmedFor = head;
    final long now = clock.millis();
    final long diff = head.deadline - now;
    // 对延迟设上限并防减法溢出：epochMilli 接近 Long.MAX_VALUE 时避免溢出成负数导致忙旋
    final long delayMillis =
        head.deadline <= now
            ? 0L
            : (diff < 0L ? MAX_HEAD_WAKE_DELAY_MILLIS : Math.min(diff, MAX_HEAD_WAKE_DELAY_MILLIS));
    headWake = current.runAt(ActorClock.currentTimeMillis() + delayMillis, headWakeAction);
  }

  private void compactIfNeeded() {
    if (cancelledCount > COMPACT_THRESHOLD && cancelledCount * 2 > queue.size()) {
      queue.removeIf(entry -> !entry.live);
      cancelledCount = 0;
    }
  }

  private void headWake() {
    headWake = null;
    wakeArmedFor = null;
    drainDue();
  }

  /**
   * 周期链句柄：持有当次已排队的底层句柄，任务执行完毕后在 finally 中重排下一拍。
   *
   * <p>取消即停止重排并撤销当前排队条目；取消与重排存在窗口竞态时，至多多执行一次当次任务，由任务自身检查关闭标志跳过副作用。
   */
  private final class PeriodicSchedule implements TimerHandle {
    private final Duration period;
    private final TimerJob<L> job;
    private volatile boolean cancelled;
    private volatile TimerHandle pending;

    PeriodicSchedule(final Duration period, final TimerJob<L> job) {
      this.period = period;
      this.job = job;
    }

    PeriodicSchedule arm() {
      rearm();
      return this;
    }

    private void rearm() {
      if (cancelled) {
        return;
      }
      final TimerHandle next =
          scheduleAfter(
              period,
              collector -> {
                try {
                  return job.run(collector);
                } finally {
                  rearm();
                }
              },
              this::rearm);
      pending = next;
      // 双向 volatile 屏障（Dekker）：若 cancel() 在 scheduleAfter 与赋值 pending 之间执行，必须补取消 next
      if (cancelled) {
        pending = null;
        next.cancel();
      }
    }

    @Override
    public void cancel() {
      cancelled = true;
      final TimerHandle current = pending;
      pending = null;
      if (current != null) {
        current.cancel();
      }
    }
  }

  /** 单槽可重定向条目：高频跨线程提前唤醒通过 AtomicLong + AtomicBoolean 合并为单次原位重排，零 Entry/cancel 垃圾。 */
  private final class SingleSlotEntry extends Entry implements RetargetableTimerHandle {
    private final long minGranularityMillis;
    private final AtomicLong desiredDeadline = new AtomicLong(Long.MAX_VALUE);
    private final AtomicBoolean syncQueued = new AtomicBoolean(false);
    private final Runnable syncAction = this::syncOnOwner;
    private volatile long armedDeadline = Long.MAX_VALUE;
    private volatile boolean slotClosed;

    private SingleSlotEntry(final TimerJob<L> job, final long minGranularityMillis) {
      super(Long.MAX_VALUE, nextSequence.getAndIncrement(), null, job, null);
      markAlreadyAdmitted();
      this.minGranularityMillis = minGranularityMillis;
    }

    @Override
    public void retargetEarlier(final long epochMilli) {
      if (slotClosed) {
        return;
      }
      final long current = desiredDeadline.get();
      final long armed = armedDeadline;
      final long now = clock.millis();
      // 幻影检测：已排程执行逾期超阈值仍未运行，强制按最小间隔立即补扫，绝不被未来到期时间推迟
      final boolean phantom = armed != Long.MAX_VALUE && armed <= now - PHANTOM_STALENESS_MILLIS;
      final long requested =
          phantom ? Math.min(epochMilli, now + minGranularityMillis) : epochMilli;
      if (!phantom
          && current != Long.MAX_VALUE
          && (requested >= current
              || (current > Long.MIN_VALUE + minGranularityMillis
                  && requested >= current - minGranularityMillis))) {
        return;
      }
      final long updated = desiredDeadline.accumulateAndGet(requested, Math::min);
      if (phantom
          || current == Long.MAX_VALUE
          || (current > Long.MIN_VALUE + minGranularityMillis
              && updated < current - minGranularityMillis)
          || (current <= Long.MIN_VALUE + minGranularityMillis && updated < current)) {
        requestSync();
      }
    }

    @Override
    public void retarget(final long epochMilli) {
      if (slotClosed) {
        return;
      }
      if (epochMilli == Long.MAX_VALUE && desiredDeadline.get() == Long.MAX_VALUE) {
        return;
      }
      desiredDeadline.accumulateAndGet(epochMilli, Math::min);
      final ActorControl current = carrier;
      if (current != null && current.isCalledFromWithinActor()) {
        syncOnOwner();
      } else {
        requestSync();
      }
    }

    @Override
    public void wakeNow() {
      if (slotClosed) {
        return;
      }
      desiredDeadline.accumulateAndGet(clock.millis(), Math::min);
      requestSync();
    }

    @Override
    public void disarm() {
      if (slotClosed) {
        return;
      }
      desiredDeadline.set(Long.MAX_VALUE);
      armedDeadline = Long.MAX_VALUE;
      final ActorControl current = carrier;
      if (current != null && current.isCalledFromWithinActor()) {
        syncOnOwner();
      } else {
        requestSync();
      }
    }

    @Override
    public void cancel() {
      slotClosed = true;
      singleSlots.remove(this);
      desiredDeadline.set(Long.MAX_VALUE);
      armedDeadline = Long.MAX_VALUE;
      super.cancel();
    }

    @Override
    void requeueDeferred(final long nextDeadline) {
      // 非 RUNNING 相位重投经 desiredDeadline 同步，避免 desiredDeadline==MAX_VALUE 与 enqueued==true 脱节
      desiredDeadline.accumulateAndGet(nextDeadline, Math::min);
      syncOnOwner();
    }

    private void requestSync() {
      final ActorControl current = carrier;
      if (current == null || slotClosed) {
        return;
      }
      if (syncQueued.compareAndSet(false, true)) {
        current.runVoid(syncAction);
      }
    }

    private void syncOnOwner() {
      syncQueued.set(false);
      if (slotClosed) {
        return;
      }
      final ActorControl current = carrier;
      if (current == null) {
        return;
      }
      final long target = desiredDeadline.get();
      if (target == Long.MAX_VALUE) {
        if (enqueued) {
          queue.remove(this);
          enqueued = false;
          live = false;
          armedDeadline = Long.MAX_VALUE;
          metrics.onDequeue();
          if (wakeArmedFor == this) {
            wakeArmedFor = null;
          }
          ensureHeadWake();
        }
        return;
      }
      if (enqueued && deadline == target) {
        // 幻影补扫：目标时刻已逾期且仍在队列中，强制清旧唤醒标记并重新 arm headWake
        armedDeadline = target;
        if (wakeArmedFor == this) {
          if (headWake != null) {
            headWake.cancel();
            headWake = null;
          }
          wakeArmedFor = null;
        }
        ensureHeadWake();
        return;
      }
      if (enqueued) {
        queue.remove(this);
      } else {
        enqueued = true;
        metrics.onEnqueue();
      }
      deadline = target;
      live = true;
      cancelled = false;
      armedDeadline = target;
      queue.add(this);
      // 单槽对象复用：引用恒等于 wakeArmedFor，必须清掉旧标记才能让 ensureHeadWake 按新 deadline 重设
      if (wakeArmedFor == this) {
        if (headWake != null) {
          headWake.cancel();
          headWake = null;
        }
        wakeArmedFor = null;
      }
      ensureHeadWake();
    }

    @Override
    void onDequeued() {
      // 执行前原子消费本次 desiredDeadline，并将 armedDeadline 复位；
      // 执行期间并发抵达的更早 retargetEarlier 会写入 desiredDeadline，在 run 结束 retarget 时通过 Math.min 保留
      desiredDeadline.set(Long.MAX_VALUE);
      armedDeadline = Long.MAX_VALUE;
    }

    @Override
    public void run() {
      if (slotClosed) {
        return;
      }
      cancelled = false;
      super.run();
    }
  }

  private class Entry implements TimerHandle, Comparable<Entry>, Runnable {

    long deadline;
    private final long sequence;
    private final Runnable plainAction;
    private final TimerJob<L> job;
    private final Runnable onAbort;
    volatile boolean cancelled;
    boolean live = true;
    boolean enqueued;

    @SuppressWarnings("unused")
    private volatile int admitState = PENDING_ADMIT;

    void markAlreadyAdmitted() {
      ENTRY_ADMIT_STATE.setOpaque(this, ENQUEUED);
    }

    void requeueDeferred(final long nextDeadline) {
      deadline = nextDeadline;
      live = true;
      ENTRY_ADMIT_STATE.setRelease(this, PENDING_ADMIT);
      admit();
    }

    void onDequeued() {}

    Entry(
        final long deadline,
        final long sequence,
        final Runnable plainAction,
        final TimerJob<L> job,
        final Runnable onAbort) {
      this.deadline = deadline;
      this.sequence = sequence;
      this.plainAction = plainAction;
      this.job = job;
      this.onAbort = onAbort;
    }

    private void admit() {
      if (!ENTRY_ADMIT_STATE.compareAndSet(this, PENDING_ADMIT, ENQUEUED)) {
        return;
      }
      if (!live || cancelled || carrier == null) {
        ENTRY_ADMIT_STATE.setRelease(this, DONE_OR_CANCELLED);
        return; // 排程请求入队前已被取消，或调度器已解绑/关闭，不再入队也不计入队列指标
      }
      enqueued = true;
      metrics.onEnqueue();
      queue.add(this);
      ensureHeadWake();
    }

    @Override
    public void cancel() {
      cancelled = true;
      if (ENTRY_ADMIT_STATE.compareAndSet(this, PENDING_ADMIT, CANCELLED_BEFORE_ADMIT)) {
        // 跨线程在 admit() 执行前即取消：admit() 将直接短路，免去一次取消邮箱消息与 lambda 分配
        return;
      }
      final ActorControl current = carrier;
      if (current != null) {
        if (current.isCalledFromWithinActor()) {
          cancelOnOwner();
        } else {
          current.runVoid(this::cancelOnOwner);
        }
      }
    }

    private void cancelOnOwner() {
      ENTRY_ADMIT_STATE.setRelease(this, DONE_OR_CANCELLED);
      if (!live) {
        return;
      }
      live = false;
      if (!enqueued) {
        return;
      }
      enqueued = false;
      metrics.onDequeue();
      if (queue.peek() == this) {
        // 被取消的是队首：立刻摘掉并连带清理后续死队首，否则排在它后面的条目只能等周期扫描
        queue.poll();
        ensureHeadWake();
      } else {
        cancelledCount++;
        compactIfNeeded();
      }
    }

    @Override
    public void run() {
      if (cancelled) {
        return;
      }
      if (abortCondition.getAsBoolean()) {
        if (onAbort != null) {
          onAbort.run();
        }
        return;
      }
      final long now = clock.millis();
      if (phaseSupplier.get() != ExecutionPhase.RUNNING) {
        if (!cancelled && carrier != null) {
          // 相位未就绪时重新入队受管（而非游离 current.schedule），保证 cancel/detach/close 可撤销
          requeueDeferred(now + scanInterval.toMillis());
        }
        return;
      }
      // 仅对真正执行的条目记录滞后与纳秒级耗时，避免重投/取消重复计入及亚毫秒截断为 0
      metrics.observeLag(Math.max(0L, now - deadline));
      final long start = System.nanoTime();
      try {
        if (plainAction != null) {
          plainAction.run();
        } else {
          execute(job);
        }
      } finally {
        metrics.observeRunTimeNanos(System.nanoTime() - start);
      }
    }

    @Override
    public int compareTo(final Entry other) {
      final int cmp = Long.compare(deadline, other.deadline);
      return cmp != 0 ? cmp : Long.compare(sequence, other.sequence);
    }
  }
}
