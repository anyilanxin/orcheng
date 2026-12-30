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
package com.anyilanxin.orcheng.actor.runtime.core;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorCondition;
import com.anyilanxin.orcheng.actor.runtime.ActorControl;
import com.anyilanxin.orcheng.actor.runtime.ScheduledTimer;
import com.anyilanxin.orcheng.actor.runtime.SchedulerLoggers;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.agrona.concurrent.ManyToOneConcurrentLinkedQueue;
import org.slf4j.Logger;

/** 继承链 64B 缓存行隔离：把生产者高频只读字段（pool/phase/gate/submitted/homeRunner）与 owner 高频写字段彻底分离。 */
abstract class ActorCellReadMostly {
  final Actor actor;
  final SchedulingGate gate = new SchedulingGate();
  final IntrusiveEnvelopeQueue submitted = new IntrusiveEnvelopeQueue();
  volatile Phases phase = Phases.CREATED;
  volatile CellRunner homeRunner;
  volatile CellPool pool;
  ActorControl control;
  SchedulerMetrics metrics;
  SchedulerMetrics.JobCounters jobCounters;

  ActorCellReadMostly(final Actor actor) {
    this.actor = actor;
  }
}

abstract class ActorCellPad extends ActorCellReadMostly {
  @SuppressWarnings("unused")
  long p00, p01, p02, p03, p04, p05, p06, p07;

  ActorCellPad(final Actor actor) {
    super(actor);
  }
}

/**
 * 单 actor 执行单元（owner 线程独占执行）。
 *
 * <p>两级队列：fastLane（owner LIFO, actor 内自提交）+ submitted（外部 MPSC FIFO, 无界——提交必达, 仅关闭/失败时拒绝,
 * 不因积压静默丢弃）。调度门见 {@link SchedulingGate}——同一 cell 在 runner 队列中至多 一个实例, 物理移除式偷取下天然单线程执行。
 *
 * <p>相位推进发生在排空点（drain 末尾）, 失败语义按相位分流（STARTED 存活 / 其他致死）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ActorCell extends ActorCellPad {

  private static final Logger LOG = SchedulerLoggers.ACTOR_LOGGER;
  private static final int SELF_POOL_CAP = 256;

  private final ArrayDeque<ActorEnvelope> fastLane = new ArrayDeque<>();
  // 全量订阅表（侵入式双链表，owner 线程独占，仅用于终态清理与 O(1) 摘除）
  private SubscriptionSlot subHead;
  private SubscriptionSlot subTail;
  private int subscriptionCount;
  // 就绪订阅队列（MPSC，事件源投递；drain O(1) 弹出消费，避免每次唤醒全表扫描）
  private final ManyToOneConcurrentLinkedQueue<SubscriptionSlot> readySubscriptions =
      new ManyToOneConcurrentLinkedQueue<>();
  private final ArrayDeque<ActorEnvelope> selfPool = new ArrayDeque<>();

  private volatile CompletableActorFuture<Void> startingFuture;
  private volatile CompletableActorFuture<Void> closeFuture;
  private boolean cleanupFinished;
  private boolean closeRequestedBeforeStarted;
  private boolean yieldRequested;
  private boolean inDrainLoop;
  private boolean mdcResolved;
  private Map<String, String> cachedMdc;
  private int pendingExecutedJobs;
  // owner 线程维护 fastLane 计数，外部负载 fastLane 为空时免去每条消息的 ArrayDeque 指针跳转与判空
  private int fastLaneSize;

  public ActorCell(final Actor actor) {
    super(actor);
  }

  // ===== 调度器侧 =====

  public void setControl(final ActorControl control) {
    this.control = control;
  }

  public ActorControl getControl() {
    return control;
  }

  public synchronized boolean onScheduled(final CellPool pool, final SchedulerMetrics metrics) {
    if (phase != Phases.CREATED) {
      return false;
    }
    this.metrics = metrics;
    this.jobCounters = metrics != null ? metrics.jobCounters(pool.poolName()) : null;
    phase = Phases.STARTING;
    startingFuture = new CompletableActorFuture<>();
    // 不在此处将 startingFuture 绑定给 onActorStarting：统一在 advancePhase 入队 onActorStarted 之后再完成
    offerInternal(ActorEnvelope.Kind.LIFECYCLE, actor::internalOnActorStarting, null);
    // 最后发布 pool（volatile 写）：tryWakeup 以 pool != null 为闸门，确保上述字段与 fastLane 中的 onActorStarting
    // 先于任何 runner 接管可见，避免并发早期提交抢在 onActorStarting 之前执行或并发写 ArrayDeque
    this.pool = pool;
    return true;
  }

  public ActorFuture<Void> getStartingFuture() {
    return startingFuture;
  }

  public ActorFuture<Void> getCloseFuture() {
    return closeFuture;
  }

  /** 唤醒信号入口（任意线程）：未调度（pool == null）或 owner 在 drain 主循环内自唤醒时跳过门操作 */
  public void wakeSignal() {
    if (isOnOwnerThread() && inDrainLoop) {
      // owner 线程在 drain 主循环内自唤醒（已完成 future 的 runOnCompletion、条件自 signal、runBehind）：
      // 写入对自己立即可见，本轮后续轮询与预算让位检查都会接住，跳过门操作避免多余重排
      return;
    }
    tryWakeup();
  }

  /**
   * 提交者侧唤醒入口（任意线程）。
   *
   * <p>未调度（pool 未注入）时不得消耗 gate 的状态转换：早期提交留在队列中，gate 保持 WAITING，由 submitActor 注入 pool 后统一
   * signalWakeup+入队。
   */
  public void tryWakeup() {
    if (pool != null && gate.signalWakeup()) {
      pool.route(this);
    }
  }

  /** gate 内部路由（tryWakeup 成功后） */
  private void routeSelf() {
    if (pool != null) {
      pool.route(this);
    }
  }

  /**
   * runner 取走 cell 后原子接管（gate WAKING_UP→RUNNING, 记录 homeRunner 供路由亲和与 owner 判定）。
   *
   * @return false 表示门不在 WAKING_UP。按门的不变量（每个 WAITING→WAKING_UP 片段恰一个入队者）不会发生：平台 runner
   *     据此抛出让载体线程失败；虚拟载体只在读到 WAKING_UP 时调用，失败则等下一次事件
   */
  public boolean claimedBy(final CellRunner runner) {
    if (gate.markRunning()) {
      // 仅在真正跨 runner 迁移时才 volatile 写 homeRunner，消除 99.9% 同 runner 续跑对读多写少缓存行的击穿
      if (homeRunner != runner) {
        homeRunner = runner;
      }
      return true;
    }
    return false;
  }

  public SchedulingGate getGate() {
    return gate;
  }

  public Phases getPhase() {
    return phase;
  }

  public String getName() {
    return actor.getName();
  }

  public Map<String, String> getContext() {
    return actor.getContext();
  }

  /** owner 线程快路径：首次解析后缓存非空 MDC 上下文，空上下文返回 null 避免每次 drain 重复判空。 */
  Map<String, String> getMdcContext() {
    if (!mdcResolved) {
      final Map<String, String> ctx = actor.getContext();
      cachedMdc = (ctx == null || ctx.isEmpty()) ? null : ctx;
      mdcResolved = true;
    }
    return cachedMdc;
  }

  public CellRunner getHomeRunner() {
    return homeRunner;
  }

  // ===== 提交路径 =====

  /** 外部提交（任意线程; submitActor 之前的早期提交合法——入队等待首次调度一并执行） */
  public <T> ActorFuture<T> submitExternal(
      final ActorEnvelope.Kind kind, final Runnable action, final Callable<T> callable) {
    if (pool == null) {
      LOG.warn("Actor '{}' 在提交调度器前收到了任务；任务已入队，待 submitActor() 调度后执行。", getName());
    }
    final Phases current = phase;
    if (current.isTerminal() || current == Phases.CLOSING || current == Phases.CLOSE_REQUESTED) {
      LOG.warn("向 actor '{}' 提交的任务在相位 {} 被拒绝；任务已丢弃。", getName(), current);
      rejectJob(current == Phases.FAILED ? "ACTOR_FAILED" : "ACTOR_CLOSED");
      return CompletableActorFuture.completedExceptionally(new IllegalStateException("Actor 已关闭"));
    }
    // 单对象融合 future 与侵入式信封（借鉴 Netty PromiseTask）：外部提交从 2 次堆分配减为 1 次
    final FutureEnvelope<T> envelope = new FutureEnvelope<>(kind, action, callable);
    jobSubmitted();
    submitted.offer(envelope);
    wakeSignal();
    return envelope;
  }

  /** actor 内自提交（owner 线程; fast-lane 立即可见） */
  public <T> ActorFuture<T> submitInternal(
      final ActorEnvelope.Kind kind, final Runnable action, final Callable<T> callable) {
    final CompletableActorFuture<T> future = new CompletableActorFuture<>();
    final Phases current = phase;
    if (current.isTerminal()) {
      LOG.warn("向终态 actor '{}'（相位 {}）自提交的任务已丢弃。", getName(), current);
      future.completeExceptionally(new IllegalStateException("Actor 已关闭"));
      return future;
    }
    final ActorEnvelope envelope = takeSelf();
    if (callable != null) {
      envelope.wrapCall(callable, future);
    } else {
      envelope.wrap(kind, action, future);
    }
    jobSubmitted();
    enqueueFastLane(envelope);
    return future;
  }

  /** actor 内自提交无返回值（owner 线程; fast-lane 立即可见, 零 future 分配） */
  public void submitInternalVoid(final ActorEnvelope.Kind kind, final Runnable action) {
    final Phases current = phase;
    if (current.isTerminal()) {
      LOG.warn("向终态 actor '{}'（相位 {}）自提交的任务已丢弃。", getName(), current);
      return;
    }
    final ActorEnvelope envelope = takeSelf();
    envelope.wrap(kind, action, null);
    jobSubmitted();
    enqueueFastLane(envelope);
  }

  /** 无返回值外部提交（fire-and-forget；调用方已确保非 owner 线程路径，直接走 tryWakeup 免重复线程上下文检查） */
  public void submitVoid(final Runnable action) {
    if (pool == null) {
      LOG.warn("Actor '{}' 在提交调度器前收到了任务；任务已入队，待 submitActor() 调度后执行。", getName());
    }
    final Phases current = phase;
    if (current.isTerminal() || current == Phases.CLOSING || current == Phases.CLOSE_REQUESTED) {
      rejectJob(current == Phases.FAILED ? "ACTOR_FAILED" : "ACTOR_CLOSED");
      return;
    }
    final ActorEnvelope envelope = new ActorEnvelope();
    envelope.wrap(ActorEnvelope.Kind.RUN, action, null);
    jobSubmitted();
    submitted.offer(envelope);
    tryWakeup();
  }

  /** runUntilDone 的重复提交（owner） */
  public void repeatInternal(final ActorEnvelope envelope) {
    enqueueFastLane(envelope);
  }

  /** runBlocking 完成（任意线程 → 外部路径） */
  public void submitBlockedDone(final Runnable continuation) {
    submitVoid(continuation);
  }

  // ===== 订阅 =====

  public ActorCondition onCondition(final String conditionName, final Runnable action) {
    final ConditionSlot slot = new ConditionSlot(action);
    addSubscription(slot);
    return new ActorCondition() {
      @Override
      public void signal() {
        slot.signal();
        enqueueReady(slot);
      }

      @Override
      public void cancel() {
        if (slot.cancelOnce()) {
          onSubscriptionCancelled(slot);
        }
      }
    };
  }

  @SuppressWarnings("unchecked")
  public <T> void onFutureCompletion(
      final ActorFuture<T> future, final BiConsumer<T, Throwable> consumer) {
    final FutureSlot slot = new FutureSlot(this, future, (BiConsumer<Object, Throwable>) consumer);
    addSubscription(slot);
    ((ActorFuture<Object>) future).onComplete(slot, CompletableActorFuture.INLINE_EXECUTOR);
  }

  public void onAllFuturesCompletion(
      final List<? extends ActorFuture<?>> futures, final Consumer<Throwable> callback) {
    // 空集合立即回调（旧调度器语义; 否则计数永不到 0, 上游 join 永久挂起）
    if (futures.isEmpty()) {
      callback.accept(null);
      return;
    }
    // 消费方经 cell 轮询串行执行，普通数组即可，无需 AtomicInteger 与锁
    final int[] pending = {futures.size()};
    final Throwable[] failure = {null};
    for (final ActorFuture<?> future : futures) {
      onFutureCompletion(
          future,
          (v, e) -> {
            if (e != null && failure[0] == null) {
              failure[0] = e;
            }
            if (--pending[0] == 0) {
              callback.accept(failure[0]);
            }
          });
    }
  }

  /** 首个完成者（成功或失败）触发 callback 恰一次; 其余成功结果交 closer 清理。空集合时 callback 永不触发。 */
  public void onFirstCompletion(
      final List<? extends ActorFuture<?>> futures,
      final BiConsumer<Object, Throwable> callback,
      final Consumer<Object> closer) {
    // 消费方经 cell 轮询串行执行, 普通布尔即可保证 once
    final boolean[] completed = {false};
    for (final ActorFuture<?> future : futures) {
      onFutureCompletion(
          future,
          (v, e) -> {
            if (!completed[0]) {
              completed[0] = true;
              callback.accept(v, e);
            } else if (e == null && closer != null) {
              closer.accept(v);
            }
          });
    }
  }

  public void addSubscription(final SubscriptionSlot slot) {
    if (slot.subLinked) {
      return;
    }
    slot.subLinked = true;
    slot.subPrev = subTail;
    slot.subNext = null;
    if (subTail != null) {
      subTail.subNext = slot;
    } else {
      subHead = slot;
    }
    subTail = slot;
    subscriptionCount++;
  }

  private void unlinkSubscription(final SubscriptionSlot slot) {
    if (!slot.subLinked) {
      return;
    }
    if (slot.subPrev != null) {
      slot.subPrev.subNext = slot.subNext;
    } else if (subHead == slot) {
      subHead = slot.subNext;
    }
    if (slot.subNext != null) {
      slot.subNext.subPrev = slot.subPrev;
    } else if (subTail == slot) {
      subTail = slot.subPrev;
    }
    slot.subPrev = null;
    slot.subNext = null;
    slot.subLinked = false;
    subscriptionCount--;
  }

  int subscriptionCount() {
    return subscriptionCount;
  }

  /** 将已就绪订阅投递至 MPSC 就绪队列（已入队或已取消时跳过）。 */
  boolean offerReady(final SubscriptionSlot slot) {
    if (slot.tryMarkQueued()) {
      readySubscriptions.offer(slot);
      return true;
    }
    return false;
  }

  void enqueueReady(final SubscriptionSlot slot) {
    if (offerReady(slot)) {
      wakeSignal();
    }
  }

  /** 取消订阅时的链表摘除：owner 线程 drain 内直接 O(1) 摘除，其余线程投递就绪队列由 owner 摘除。 */
  void onSubscriptionCancelled(final SubscriptionSlot slot) {
    if (isOnOwnerThread() && inDrainLoop) {
      unlinkSubscription(slot);
      return;
    }
    if (slot.tryMarkQueuedIgnoreCancel()) {
      readySubscriptions.offer(slot);
      wakeSignal();
    }
  }

  /** 定时器（owner 线程调用; 路由到当前 runner 的 TimerHub） */
  public ScheduledTimer scheduleTimer(
      final long deadlineMillis,
      final Runnable action,
      final boolean recurring,
      final long periodMillis) {
    return scheduleTimer(deadlineMillis, action, recurring, periodMillis, null);
  }

  /** 带终态中止回调的定时器（owner 线程调用; actor 终态清理时若定时器未取消则触发 onAbort） */
  public ScheduledTimer scheduleTimer(
      final long deadlineMillis,
      final Runnable action,
      final boolean recurring,
      final long periodMillis,
      final Runnable onAbort) {
    final CellRunner runner = currentRunner();
    final TimerSlot slot =
        runner.getTimers().schedule(this, deadlineMillis, action, recurring, periodMillis);
    if (onAbort != null) {
      slot.setOnAbort(onAbort);
    }
    return runner.getTimers().handle(slot);
  }

  public void runBlocking(final Runnable runnable, final Consumer<Throwable> completion) {
    final CellRunner runner = currentRunner();
    runner
        .getBlocking()
        .submit(() -> {
          Throwable error = null;
          try {
            runnable.run();
          } catch (final Throwable t) {
            error = t;
          }
          final Throwable captured = error;
          submitBlockedDone(() -> {
            if (completion != null) {
              completion.accept(captured);
            }
          });
        });
  }

  // ===== 关闭 / 失败 =====

  /**
   * 关闭入口（任意线程）。closeFuture 双检锁保证并发关闭只初始化一次、只投递一次关闭请求； 非 owner 线程经 submitted 队列转交（fastLane 是 owner
   * 线程专属 ArrayDeque，外部直写会与 drain 竞争）， owner 线程保持 fastLane 低延迟。CREATED
   * 相位未调度无处执行，由唯一赢家线程直接终态并清理早期入队任务。
   */
  public ActorFuture<Void> closeAsync() {
    if (closeFuture == null) {
      boolean completeImmediately = false;
      synchronized (this) {
        if (closeFuture == null) {
          closeFuture = new CompletableActorFuture<>();
          if (phase == Phases.CREATED) {
            phase = Phases.CLOSED;
            cleanupFinished = true;
            completeImmediately = true;
          } else if (cleanupFinished) {
            completeImmediately = true;
          } else if (isOnOwnerThread()) {
            offerInternal(ActorEnvelope.Kind.CLOSE_REQUEST, this::requestClose, null);
          } else {
            final ActorEnvelope envelope = new ActorEnvelope();
            envelope.wrap(ActorEnvelope.Kind.CLOSE_REQUEST, this::requestClose, null);
            submitted.offer(envelope);
          }
        }
      }
      if (completeImmediately) {
        // 未调度或终态清理已完成: 排空遗留外部任务并立即完成 closeFuture（锁外执行, 完成回调不进临界区）
        MailboxNode queued;
        while ((queued = submitted.poll()) != null) {
          failEnvelope(queued, new IllegalStateException("Actor 已关闭"));
          queued.clearPayload();
        }
        closeFuture.complete(null);
      } else {
        wakeSignal();
      }
    }
    return closeFuture;
  }

  private void requestClose() {
    if (phase == Phases.STARTED) {
      phase = Phases.CLOSE_REQUESTED;
      // fastLane 丢弃并 fail
      ActorEnvelope envelope;
      while ((envelope = pollFastLane()) != null) {
        failEnvelope(envelope, new IllegalStateException("Actor 已关闭"));
      }
      actor.internalOnActorCloseRequested();
    } else if (phase == Phases.STARTING) {
      closeRequestedBeforeStarted = true;
    }
  }

  /** 显式失败（control.fail; 任意相位致死）。非 owner 线程调用时经 submitted 队列转交 owner 执行。 */
  public void failNow(final Throwable error) {
    if (!phase.isTerminal()) {
      if (pool == null) {
        synchronized (this) {
          if (pool == null) {
            if (!phase.isTerminal()) {
              transitionFailed(error, null);
            }
            return;
          }
        }
      }
      if (!isOnOwnerThread()) {
        // fastLane/subscriptions 与 actor 失败钩子均为 owner 线程专属，死亡处理不能在调用方线程直闯
        final ActorEnvelope envelope = new ActorEnvelope();
        envelope.wrap(
            ActorEnvelope.Kind.RUN,
            () -> {
              if (!phase.isTerminal()) {
                transitionFailed(error, null);
              }
            },
            null);
        submitted.offer(envelope);
        wakeSignal();
        return;
      }
      transitionFailed(error, null);
    }
  }

  public boolean isClosing() {
    final Phases p = phase;
    return p == Phases.CLOSE_REQUESTED || p == Phases.CLOSING || p.isTerminal();
  }

  public boolean isClosed() {
    return phase.isTerminal();
  }

  // ===== 执行（owner 线程） =====

  /**
   * 单次排空的工作预算（信封数 + 订阅轮询次数）：到量即让位——经四态门直接重排，排到同池其他 cell 之后，避免热点 actor 长期独占载体线程饿死同池其他 actor
   * 与外部提交的控制指令。
   */
  private static final int DRAIN_BUDGET = 256;

  /**
   * 公平性连续消费上限：fastLane 连续消费到此上限优先切 submitted；fastLane + submitted 连续消费到此上限强制轮询一次
   * readySubscriptions，防止外部洪泛或自提交洪泛永久饿死定时器/Condition/Future 回调与跨线程取消清理。
   */
  private static final int ENVELOPE_FAIR_STREAK = 16;

  /** 单次排空时间片上限（4ms）：每 8 条检查一次时钟，在热路径零显著开销与重任务尾延迟保护之间取得平衡。 */
  private static final long DRAIN_DEADLINE_NANOS = 4_000_000L;

  private static final int DRAIN_DEADLINE_CHECK_MASK = 7;

  private enum YieldReason {
    BUDGET,
    DEADLINE
  }

  /**
   * 排空执行入口：STARTED 稳态走紧凑热路径 {@link #drainStarted(long)}（免冷分支干扰 C2 内联与反优化），其余生命周期相位走 {@link
   * #drainLifecycle}。
   */
  public void drain() {
    // 无指标时延迟到第 2 条任务前才采样 nanoTime，单条短排空（PingPong / SyncRTT）零时钟系统调用
    final long drainStartNanos = jobCounters != null ? System.nanoTime() : 0L;
    YieldReason yieldReason = null;
    inDrainLoop = true;
    try {
      if (phase == Phases.STARTED) {
        yieldReason = drainStarted(drainStartNanos);
      } else {
        yieldReason = drainLifecycle(drainStartNanos, 0, 0, 0, false);
      }
      if (yieldReason != null && jobCounters != null) {
        recordYieldMetric(yieldReason);
      }
      // 推进相位前复位：advancePhase 可能同步触发回调（如 startingFuture 完成）调 wakeSignal，
      // 此时须正常走门状态转换（RUNNING→RUNNING_NOTIFIED）以免 finishDrain 漏掉新唤醒
      inDrainLoop = false;
      if (phase != Phases.STARTED) {
        advancePhaseAfterDrain(yieldReason);
      }
    } catch (final Throwable t) {
      // 在放开调度门之前处理逃逸异常（如 future 回调抛 Error），避免载体在无门状态下并发修改 cell 或误改他人门状态
      handleUncaughtDrainError(t);
    } finally {
      inDrainLoop = false;
      if (pendingExecutedJobs > 0) {
        flushExecutedJobs();
      }
      if (jobCounters != null) {
        jobCounters.recordDrainDuration(System.nanoTime() - drainStartNanos);
      }
      // 任何退出路径（含死亡与未捕获 Error）都必须走休眠收尾：VirtualCarrier 以 终态+WAITING 判定退线程，
      // 跳过会令门停在 RUNNING、载体永久驻留
      finishDrain(yieldReason != null);
    }
  }

  /**
   * STARTED 稳态紧凑热路径（字节码控制在 C2 {@code FreqInlineSize} 以内）：与启停/关闭/异常冷路径彻底隔离，避免 {@code close()} 等冷分支触发
   * uncommon trap 反优化；{@code fastLaneSize == 0} 时跳过 {@code ArrayDeque} 直接消费外部 MPSC 队列。
   */
  private YieldReason drainStarted(long drainStartNanos) {
    int executed = 0;
    int fastStreak = 0;
    int envelopeStreak = 0;
    boolean preferOther = false;
    while (true) {
      if (envelopeStreak >= ENVELOPE_FAIR_STREAK) {
        envelopeStreak = 0;
        if (subscriptionCount > 0 && !readySubscriptions.isEmpty()) {
          final int fairSubResult = pollOneReadySubscription();
          if (fairSubResult < 0) {
            return null;
          }
          if (fairSubResult > 0) {
            preferOther = false;
            final YieldReason yr = checkYield(++executed, drainStartNanos);
            if (yr != null) {
              return yr;
            }
            if (phase != Phases.STARTED) {
              return drainLifecycle(drainStartNanos, executed, fastStreak, envelopeStreak, false);
            }
            continue;
          }
        }
      }
      MailboxNode envelope;
      if (fastLaneSize == 0) {
        preferOther = false;
        fastStreak = 0;
        envelope = submitted.poll();
      } else {
        envelope = pollWithFastLaneFairness(preferOther, fastStreak);
        if (envelope == null && !readySubscriptions.isEmpty()) {
          final int fairSubResult = pollOneReadySubscription();
          if (fairSubResult < 0) {
            return null;
          }
          if (fairSubResult > 0) {
            preferOther = false;
            fastStreak = 0;
            envelopeStreak = 0;
            final YieldReason yr = checkYield(++executed, drainStartNanos);
            if (yr != null) {
              return yr;
            }
            if (phase != Phases.STARTED) {
              return drainLifecycle(drainStartNanos, executed, fastStreak, envelopeStreak, false);
            }
            continue;
          }
        }
        if (envelope == null) {
          envelope = pollFastLane();
          if (envelope != null) {
            fastStreak++;
          } else {
            envelope = submitted.poll();
            fastStreak = 0;
          }
        } else {
          preferOther = false;
          fastStreak = 0;
        }
      }
      if (envelope != null) {
        if (executed == 1 && drainStartNanos == 0L) {
          drainStartNanos = System.nanoTime();
        }
        final ExecuteOutcome outcome = executeStarted(envelope);
        if (outcome == ExecuteOutcome.EXECUTED) {
          if (jobCounters != null) {
            countExecuted(envelope);
          }
          releaseSelf(envelope);
        } else if (outcome == ExecuteOutcome.FATAL) {
          return null;
        } else {
          preferOther = true;
        }
        envelopeStreak++;
        final YieldReason yr = checkYield(++executed, drainStartNanos);
        if (yr != null) {
          return yr;
        }
        if (phase != Phases.STARTED) {
          return drainLifecycle(drainStartNanos, executed, fastStreak, envelopeStreak, preferOther);
        }
        continue;
      }
      if (subscriptionCount > 0 && !readySubscriptions.isEmpty()) {
        final int subResult = pollOneReadySubscription();
        if (subResult < 0) {
          return null;
        }
        if (subResult > 0) {
          if (executed == 1 && drainStartNanos == 0L) {
            drainStartNanos = System.nanoTime();
          }
          fastStreak = 0;
          envelopeStreak = 0;
          final YieldReason yr = checkYield(++executed, drainStartNanos);
          if (yr != null) {
            return yr;
          }
          if (phase != Phases.STARTED) {
            return drainLifecycle(
                drainStartNanos, executed, fastStreak, envelopeStreak, preferOther);
          }
          continue;
        }
      }
      return null;
    }
  }

  private MailboxNode pollWithFastLaneFairness(final boolean preferOther, final int fastStreak) {
    if (preferOther || fastStreak >= ENVELOPE_FAIR_STREAK) {
      return submitted.poll();
    }
    return null;
  }

  /** 非 STARTED 生命周期相位（STARTING / CLOSE_REQUESTED / CLOSING / CLOSED / FAILED）排空冷路径。 */
  private YieldReason drainLifecycle(
      long drainStartNanos, int executed, int fastStreak, int envelopeStreak, boolean preferOther) {
    while (true) {
      if (phase == Phases.STARTING && fastLaneSize == 0 && readySubscriptions.isEmpty()) {
        // 启动期 fastLane 与订阅均已排空即先行推进至 STARTED，防止外部任务抢跑在 onActorStarted 之前
        inDrainLoop = false;
        advancePhase();
        inDrainLoop = true;
        fastStreak = 0;
        envelopeStreak = 0;
        preferOther = false;
        continue;
      }
      if (envelopeStreak >= ENVELOPE_FAIR_STREAK) {
        envelopeStreak = 0;
        final int fairSubResult = pollOneReadySubscription();
        if (fairSubResult < 0) {
          return null;
        }
        if (fairSubResult > 0) {
          preferOther = false;
          final YieldReason yr = checkYield(++executed, drainStartNanos);
          if (yr != null) {
            return yr;
          }
          continue;
        }
      }
      MailboxNode envelope = null;
      if (phase != Phases.STARTING && (preferOther || fastStreak >= ENVELOPE_FAIR_STREAK)) {
        preferOther = false;
        envelope = submitted.poll();
        if (envelope != null) {
          fastStreak = 0;
        } else {
          final int fairSubResult = pollOneReadySubscription();
          if (fairSubResult < 0) {
            return null;
          }
          if (fairSubResult > 0) {
            fastStreak = 0;
            envelopeStreak = 0;
            final YieldReason yr = checkYield(++executed, drainStartNanos);
            if (yr != null) {
              return yr;
            }
            continue;
          }
        }
      }
      if (envelope == null) {
        envelope = pollFastLane();
        if (envelope != null) {
          fastStreak++;
        } else if (phase != Phases.STARTING) {
          envelope = submitted.poll();
          fastStreak = 0;
        }
      }
      if (envelope != null) {
        if (phase.isTerminal() && envelope.getKind() != ActorEnvelope.Kind.LIFECYCLE) {
          failEnvelope(envelope, new IllegalStateException("Actor 已关闭"));
          releaseIfDisposable(envelope);
          continue;
        }
        if (executed == 1 && drainStartNanos == 0L) {
          drainStartNanos = System.nanoTime();
        }
        final ExecuteOutcome outcome = execute(envelope);
        if (outcome == ExecuteOutcome.FATAL) {
          return null;
        }
        if (outcome == ExecuteOutcome.RETAINED) {
          preferOther = true;
        }
        if (outcome == ExecuteOutcome.EXECUTED) {
          countExecuted(envelope);
          releaseSelf(envelope);
        }
        envelopeStreak++;
        final YieldReason yr = checkYield(++executed, drainStartNanos);
        if (yr != null) {
          return yr;
        }
        continue;
      }
      final int subResult = pollOneReadySubscription();
      if (subResult < 0) {
        return null;
      }
      if (subResult > 0) {
        if (executed == 1 && drainStartNanos == 0L) {
          drainStartNanos = System.nanoTime();
        }
        fastStreak = 0;
        envelopeStreak = 0;
        final YieldReason yr = checkYield(++executed, drainStartNanos);
        if (yr != null) {
          return yr;
        }
        continue;
      }
      return null;
    }
  }

  private void recordYieldMetric(final YieldReason yieldReason) {
    if (yieldReason == YieldReason.BUDGET) {
      jobCounters.incDrainYieldedBudget();
    } else {
      jobCounters.incDrainYieldedDeadline();
    }
  }

  private void advancePhaseAfterDrain(final YieldReason yieldReason) {
    if (yieldReason == null) {
      advancePhase();
    } else if (phase == Phases.STARTING && fastLaneSize == 0 && readySubscriptions.isEmpty()) {
      advancePhase();
    }
  }

  private void handleUncaughtDrainError(final Throwable t) {
    LOG.error("Actor '{}' 排空执行发生未捕获异常；将在释放调度门前转入 FAILED。", getName(), t);
    transitionFailed(t, null);
  }

  private YieldReason checkYield(final int executed, final long drainStartNanos) {
    if (executed >= DRAIN_BUDGET) {
      return hasPendingWork() ? YieldReason.BUDGET : null;
    }
    if ((executed & DRAIN_DEADLINE_CHECK_MASK) == 0
        && drainStartNanos != 0L
        && System.nanoTime() - drainStartNanos >= DRAIN_DEADLINE_NANOS
        && hasPendingWork()) {
      return YieldReason.DEADLINE;
    }
    return null;
  }

  /**
   * 四态门收尾协议：有让位、owner {@code fastLane} 非空或并发 {@code RUNNING_NOTIFIED} 时由门直接转 {@code WAKING_UP}
   * 并路由入队；否则原子 {@code CAS(RUNNING→WAITING)} 安全休眠。
   *
   * <p>不再在收尾处额外读 {@code submitted.isEmpty()}（避免与多生产者高频 {@code TAIL XCHG} 争用同一缓存行）：任何外部投递都在入队后调用
   * {@code signalWakeup()}，与本处的 {@code CAS(RUNNING→WAITING)} 构成完整 Dekker 护栏，零丢唤醒。
   */
  void finishDrain(final boolean yielded) {
    if (gate.trySleepOrRequeue(yielded || fastLaneSize > 0)) {
      routeSelf();
    }
  }

  /** 复查专用队列非空判断: fastLaneSize/submitted/readySubscriptions 并发读不抛异常, 漏读路径必然伴随唤醒票。 */
  private boolean hasQueuedEnvelopes() {
    return fastLaneSize > 0 || !submitted.isEmpty() || !readySubscriptions.isEmpty();
  }

  boolean hasPendingSubmitted() {
    return !submitted.isEmpty();
  }

  /** 是否有待处理工作（全走 O(1) 队列检查，不再全表扫描订阅）。 */
  private boolean hasPendingWork() {
    return hasQueuedEnvelopes();
  }

  private enum ExecuteOutcome {
    EXECUTED,
    RETAINED,
    FATAL
  }

  /** STARTED 稳态精简执行热路径：仅内联 RUN/CALL，其余冷类型委托 {@link #execute(MailboxNode)}，防止关闭/生命周期触发 C2 反优化。 */
  private ExecuteOutcome executeStarted(final MailboxNode envelope) {
    final ActorEnvelope.Kind kind = envelope.getKind();
    if (kind == ActorEnvelope.Kind.RUN) {
      try {
        envelope.getAction().run();
        final ActorFuture<Object> future = envelope.getFuture();
        if (future != null) {
          completeAfterAction(future, null);
        }
        return ExecuteOutcome.EXECUTED;
      } catch (final Throwable t) {
        return handleFailure(envelope, t) ? ExecuteOutcome.EXECUTED : ExecuteOutcome.FATAL;
      }
    }
    if (kind == ActorEnvelope.Kind.CALL) {
      try {
        final Object result = envelope.getCallable().call();
        final ActorFuture<Object> future = envelope.getFuture();
        if (future != null) {
          completeAfterAction(future, result);
        }
        return ExecuteOutcome.EXECUTED;
      } catch (final Throwable t) {
        return handleFailure(envelope, t) ? ExecuteOutcome.EXECUTED : ExecuteOutcome.FATAL;
      }
    }
    return execute(envelope);
  }

  private void completeAfterAction(final ActorFuture<Object> future, final Object result) {
    if (phase.isTerminal()) {
      if (!future.isDone()) {
        future.completeExceptionally(new IllegalStateException("Actor 已失败"));
      }
    } else {
      future.complete(result);
    }
  }

  private ExecuteOutcome execute(final MailboxNode envelope) {
    try {
      switch (envelope.getKind()) {
        case RUN, LIFECYCLE -> {
          envelope.getAction().run();
          if (phase.isTerminal()) {
            failEnvelopeIfPending(envelope, new IllegalStateException("Actor 已失败"));
          } else {
            completeEnvelope(envelope, null);
          }
        }
        case CALL -> {
          final Object result = envelope.getCallable().call();
          if (phase.isTerminal()) {
            failEnvelopeIfPending(envelope, new IllegalStateException("Actor 已失败"));
          } else {
            completeEnvelope(envelope, result);
          }
        }
        case CLOSE_REQUEST -> {
          envelope.getAction().run();
          return ExecuteOutcome.RETAINED;
        }
        case SUBSCRIPTION -> {
          final SubscriptionSlot slot = envelope.getSlot();
          if (slot instanceof final FutureSlot futureSlot) {
            futureSlot.runConsumer();
          } else if (slot.getAction() != null) {
            slot.getAction().run();
          }
        }
        case REPEAT -> {
          try {
            envelope.getAction().run();
          } catch (final Throwable t) {
            yieldRequested = false;
            throw t;
          }
          if (yieldRequested) {
            yieldRequested = false;
            repeatInternal((ActorEnvelope) envelope);
            return ExecuteOutcome.RETAINED;
          }
          if (phase.isTerminal()) {
            failEnvelopeIfPending(envelope, new IllegalStateException("Actor 已失败"));
          } else {
            completeEnvelope(envelope, null);
          }
        }
      }
      return ExecuteOutcome.EXECUTED;
    } catch (final Throwable t) {
      return handleFailure(envelope, t) ? ExecuteOutcome.EXECUTED : ExecuteOutcome.FATAL;
    }
  }

  private boolean handleFailure(final MailboxNode envelope, final Throwable t) {
    if (phase == Phases.STARTED && envelope.getKind() != ActorEnvelope.Kind.LIFECYCLE) {
      // 存活: 记日志 + fail 该 job future
      LOG.error(
          "Actor '{}' 任务执行失败（kind={}，phase={}）；actor 保持存活。",
          getName(),
          envelope.getKind(),
          phase,
          t);
      try {
        actor.internalHandleFailure(t);
      } catch (final Throwable hookError) {
        LOG.error("Actor '{}' 的 handleFailure 钩子执行失败", getName(), hookError);
      }
      failEnvelopeIfPending(envelope, t);
      return true;
    }
    transitionFailed(t, envelope);
    return false;
  }

  private void transitionFailed(final Throwable error, final MailboxNode current) {
    if (phase.isTerminal()) {
      // 终态不可逆（幂等）：避免订阅/动作内已调用 fail() 后再抛异常触发二次 onActorFailed 与指标双计
      if (current != null) {
        failEnvelopeIfPending(current, error);
      }
      return;
    }
    LOG.error("Actor '{}' 在相位 {} 失败；已进入终态，后续任务将被全部拒绝。", getName(), phase, error);
    phase = Phases.FAILED;
    if (metrics != null) {
      metrics.incActorFailed();
    }
    // 当前正在执行的信封已不在两级队列中，须单独失败其 future，否则提交方永挂；若 future 在回调抛出前已完成则跳过，
    // 否则二次完成抛出的 IllegalStateException 会中断 transitionFailed 导致 onActorFailed 与 closeFuture 永不执行
    if (current != null) {
      failEnvelopeIfPending(current, error);
    }
    MailboxNode envelope;
    while ((envelope = pollFastLane()) != null) {
      failEnvelope(envelope, error);
    }
    while ((envelope = submitted.poll()) != null) {
      failEnvelope(envelope, error);
      envelope.clearPayload();
    }
    if (startingFuture != null && !startingFuture.isDone()) {
      startingFuture.completeExceptionally(error);
    }
    // 与关闭路径同一套订阅清理: 不清理的话虚拟池下载体已退线程, 挂起的 future 续接
    // 会静默丢失（外层链永挂）; 平台池下又仍会被轮询执行——两种池行为还不一致
    failAndClearSubscriptions("Actor '" + getName() + "' 已失败");
    try {
      actor.internalOnActorFailed();
    } catch (final Throwable t) {
      LOG.error("Actor '{}' 的 onActorFailed 钩子执行失败", getName(), t);
    }
    // 与 closeAsync() 互斥：保证 closeFuture 由唯一赢家线程完成一次，消除二次完成与永挂竞态
    final CompletableActorFuture<Void> closeToFail;
    synchronized (this) {
      cleanupFinished = true;
      closeToFail = closeFuture;
    }
    if (closeToFail != null && !closeToFail.isDone()) {
      closeToFail.completeExceptionally(error);
    }
  }

  /**
   * 终态订阅清理: 未消费的 future 续接不能被静默丢弃——订阅列表即将清空, 轮询永不再发生, 不异常完成消费方会导致上游 future 完成丢失（链永挂、无日志）。
   * failConsumer 必须先于 cancel() 执行（对已取消槽位是 no-op）。
   */
  private void failAndClearSubscriptions(final String message) {
    SubscriptionSlot ready;
    while ((ready = readySubscriptions.poll()) != null) {
      ready.clearQueued();
    }
    // 侵入式链表头部弹出并摘除：消费方回调若重入 addSubscription 追加到尾部，循环会继续覆盖并异常完成，不会 CME 或泄漏
    while (subHead != null) {
      final SubscriptionSlot slot = subHead;
      unlinkSubscription(slot);
      if (slot instanceof final FutureSlot futureSlot) {
        try {
          futureSlot.failConsumer(new IllegalStateException(message));
        } catch (final RuntimeException e) {
          LOG.error("终态清理时异常完成挂起的 future 订阅失败", e);
        }
      }
      if (slot instanceof final TimerSlot timerSlot) {
        try {
          timerSlot.abort();
        } catch (final RuntimeException e) {
          LOG.error("终态清理时中止定时器订阅失败", e);
        }
      } else {
        slot.cancel();
      }
    }
  }

  @SuppressWarnings("unchecked")
  private void failEnvelopeIfPending(final MailboxNode envelope, final Throwable error) {
    final ActorFuture<Object> future = envelope.getFuture();
    if (future != null && !future.isDone()) {
      future.completeExceptionally(error);
    }
  }

  @SuppressWarnings("unchecked")
  private void completeEnvelope(final MailboxNode envelope, final Object result) {
    final ActorFuture<Object> future = envelope.getFuture();
    if (future != null) {
      future.complete(result);
    }
  }

  @SuppressWarnings("unchecked")
  private void failEnvelope(final MailboxNode envelope, final Throwable error) {
    final ActorFuture<Object> future = envelope.getFuture();
    if (future != null) {
      future.completeExceptionally(error);
    }
  }

  private void advancePhase() {
    if (phase == Phases.STARTING) {
      phase = Phases.STARTED;
      if (metrics != null) {
        metrics.incActorStarted();
      }
      offerInternal(ActorEnvelope.Kind.LIFECYCLE, this::runOnActorStartedAndComplete, null);
      if (closeRequestedBeforeStarted) {
        closeRequestedBeforeStarted = false;
        // 排在 onActorStarted 之后再触发关闭请求，避免 requestClose 清空 fastLane 误丢 onActorStarted
        offerInternal(ActorEnvelope.Kind.CLOSE_REQUEST, this::requestClose, null);
      }
    } else if (phase == Phases.CLOSE_REQUESTED) {
      phase = Phases.CLOSING;
      offerInternal(ActorEnvelope.Kind.LIFECYCLE, actor::internalOnActorClosing, null);
    } else if (phase == Phases.CLOSING) {
      phase = Phases.CLOSED;
      if (metrics != null) {
        metrics.incActorClosed();
      }
      offerInternal(ActorEnvelope.Kind.LIFECYCLE, this::runOnActorClosedAndCleanup, null);
    }
  }

  private void runOnActorStartedAndComplete() {
    actor.internalOnActorStarted();
    if (!phase.isTerminal() && startingFuture != null && !startingFuture.isDone()) {
      startingFuture.complete(null);
    }
  }

  private void runOnActorClosedAndCleanup() {
    try {
      actor.internalOnActorClosed();
    } catch (final Throwable t) {
      // CLOSED 为终态：关闭钩子异常不可外抛至 handleFailure 把相位翻成 FAILED
      LOG.error("Actor '{}' 的 onActorClosed 钩子执行失败", getName(), t);
    } finally {
      failAndClearSubscriptions("Actor '" + getName() + "' 已关闭");
      MailboxNode envelope;
      while ((envelope = submitted.poll()) != null) {
        failEnvelope(envelope, new IllegalStateException("Actor 已关闭"));
        envelope.clearPayload();
      }
      final CompletableActorFuture<Void> closeToComplete;
      synchronized (this) {
        cleanupFinished = true;
        closeToComplete = closeFuture;
      }
      if (closeToComplete != null && !closeToComplete.isDone()) {
        closeToComplete.complete(null);
      }
    }
  }

  /**
   * 消费一条就绪订阅（O(1) 弹出 + 直接执行槽位免 {@code ActorEnvelope} 借还 + O(1) 侵入式摘除，每条计 1 点 drain 预算）。
   *
   * @return 0=无就绪订阅；1=已处理一条；-1=致命失败（相位已转 FAILED）
   */
  private int pollOneReadySubscription() {
    final SubscriptionSlot slot = readySubscriptions.poll();
    if (slot == null) {
      return 0;
    }
    // 先以 volatile 写清空入队标记（StoreLoad 屏障），再读 cancelled 与到期状态，封死与并发信号/取消的漏唤醒竞态
    slot.clearQueued();
    if (phase.isTerminal() || slot.isCancelled()) {
      unlinkSubscription(slot);
      return 1;
    }
    if (!slot.pollDue()) {
      return 1;
    }
    try {
      if (slot instanceof final FutureSlot futureSlot) {
        futureSlot.runConsumer();
      } else if (slot.getAction() != null) {
        slot.getAction().run();
      }
    } catch (final Throwable t) {
      if (!handleSubscriptionFailure(t)) {
        return -1;
      }
    }
    if (jobCounters != null) {
      pendingExecutedJobs++;
    }
    if (phase.isTerminal()) {
      return 1;
    }
    // 一次性订阅消费完即摘除（O(1)）：FutureSlot 与非 recurring 的 TimerSlot 都只触发一次
    if (slot instanceof FutureSlot
        || (slot instanceof final TimerSlot timer && !timer.isRecurring())) {
      unlinkSubscription(slot);
    }
    return 1;
  }

  private boolean handleSubscriptionFailure(final Throwable t) {
    if (phase == Phases.STARTED) {
      LOG.error(
          "Actor '{}' 任务执行失败（kind={}，phase={}）；actor 保持存活。",
          getName(),
          ActorEnvelope.Kind.SUBSCRIPTION,
          phase,
          t);
      try {
        actor.internalHandleFailure(t);
      } catch (final Throwable hookError) {
        LOG.error("Actor '{}' 的 handleFailure 钩子执行失败", getName(), hookError);
      }
      return true;
    }
    transitionFailed(t, null);
    return false;
  }

  // ===== 指标 =====

  private void jobSubmitted() {
    if (pool != null && jobCounters != null) {
      jobCounters.incSubmitted();
    }
  }

  /** 生命周期/关闭信封不计入 job 执行指标；drain 内累计，退出前批量上报 */
  private void countExecuted(final MailboxNode envelope) {
    if (jobCounters != null
        && envelope.getKind() != ActorEnvelope.Kind.LIFECYCLE
        && envelope.getKind() != ActorEnvelope.Kind.CLOSE_REQUEST) {
      pendingExecutedJobs++;
    }
  }

  private void flushExecutedJobs() {
    if (pendingExecutedJobs > 0) {
      final int count = pendingExecutedJobs;
      pendingExecutedJobs = 0;
      if (jobCounters != null) {
        jobCounters.incExecuted(count);
      }
    }
  }

  private void rejectJob(final String reason) {
    if (metrics != null && pool != null) {
      metrics.incJobRejected(pool.poolName(), reason);
    }
  }

  // ===== owner 私有 =====

  private ActorEnvelope takeSelf() {
    final ActorEnvelope envelope = selfPool.poll();
    return envelope != null ? envelope : new ActorEnvelope();
  }

  /** RUN/LIFECYCLE/SUBSCRIPTION 一次性信封执行后回 owner 池 */
  private void releaseIfDisposable(final MailboxNode envelope) {
    if (envelope.getKind() != ActorEnvelope.Kind.REPEAT
        && envelope.getKind() != ActorEnvelope.Kind.CLOSE_REQUEST) {
      releaseSelf(envelope);
    }
  }

  private void releaseSelf(final MailboxNode envelope) {
    if (envelope.isExternal()) {
      // 侵入式 Vyukov MPSC 出队的最新信封暂充当新哨兵 head：仅清任务载荷防 GC 滞留，不放回 selfPool
      envelope.clearPayload();
      return;
    }
    final ActorEnvelope pooled = (ActorEnvelope) envelope;
    pooled.reset();
    if (selfPool.size() < SELF_POOL_CAP) {
      selfPool.push(pooled);
    }
  }

  private void enqueueFastLane(final ActorEnvelope envelope) {
    fastLane.addLast(envelope);
    fastLaneSize++;
  }

  private ActorEnvelope pollFastLane() {
    if (fastLaneSize == 0) {
      return null;
    }
    final ActorEnvelope envelope = fastLane.poll();
    if (envelope != null) {
      fastLaneSize--;
    }
    return envelope;
  }

  private void offerInternal(
      final ActorEnvelope.Kind kind, final Runnable action, final ActorFuture<?> future) {
    final ActorEnvelope envelope = takeSelf();
    envelope.wrap(kind, action, future);
    enqueueFastLane(envelope);
  }

  private CellRunner currentRunner() {
    final CellRunner runner = homeRunner;
    if (isOnOwnerThread() && runner != null) {
      return runner;
    }
    throw new IllegalStateException("actor 操作必须在 actor " + getName() + " 内调用");
  }

  private boolean isOnOwnerThread() {
    return control != null && control.isCalledFromWithinActor();
  }

  /** runUntilDone 的让步标记 */
  public void yieldThread() {
    yieldRequested = true;
  }
}
