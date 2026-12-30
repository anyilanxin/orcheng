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
public final class ActorCell {

  private static final Logger LOG = SchedulerLoggers.ACTOR_LOGGER;
  private static final int SELF_POOL_CAP = 256;

  private final Actor actor;
  private final SchedulingGate gate = new SchedulingGate();
  private final ArrayDeque<ActorEnvelope> fastLane = new ArrayDeque<>();
  private final ManyToOneConcurrentLinkedQueue<ActorEnvelope> submitted =
      new ManyToOneConcurrentLinkedQueue<>();
  // 全量订阅表（侵入式双链表，owner 线程独占，仅用于终态清理与 O(1) 摘除）
  private SubscriptionSlot subHead;
  private SubscriptionSlot subTail;
  private int subscriptionCount;
  // 就绪订阅队列（MPSC，事件源投递；drain O(1) 弹出消费，避免每次唤醒全表扫描）
  private final ManyToOneConcurrentLinkedQueue<SubscriptionSlot> readySubscriptions =
      new ManyToOneConcurrentLinkedQueue<>();
  private final ArrayDeque<ActorEnvelope> selfPool = new ArrayDeque<>();

  private volatile Phases phase = Phases.CREATED;
  private volatile CellRunner homeRunner;
  private volatile CellPool pool;
  private SchedulerMetrics metrics;
  private SchedulerMetrics.JobCounters jobCounters;

  private ActorControl control;
  private volatile CompletableActorFuture<Void> startingFuture;
  private volatile CompletableActorFuture<Void> closeFuture;
  private boolean cleanupFinished;
  private boolean closeRequestedBeforeStarted;
  private boolean yieldRequested;
  private boolean inDrainLoop;
  private int pendingExecutedJobs;

  public ActorCell(final Actor actor) {
    this.actor = actor;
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
      homeRunner = runner;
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

  public CellRunner getHomeRunner() {
    return homeRunner;
  }

  // ===== 提交路径 =====

  /** 外部提交（任意线程; submitActor 之前的早期提交合法——入队等待首次调度一并执行） */
  public <T> ActorFuture<T> submitExternal(
      final ActorEnvelope.Kind kind, final Runnable action, final Callable<T> callable) {
    final CompletableActorFuture<T> future = new CompletableActorFuture<>();
    if (pool == null) {
      LOG.warn("Actor '{}' 在提交调度器前收到了任务；任务已入队，待 submitActor() 调度后执行。", getName());
    }
    final Phases current = phase;
    if (current.isTerminal() || current == Phases.CLOSING || current == Phases.CLOSE_REQUESTED) {
      LOG.warn("向 actor '{}' 提交的任务在相位 {} 被拒绝；任务已丢弃。", getName(), current);
      rejectJob(current == Phases.FAILED ? "ACTOR_FAILED" : "ACTOR_CLOSED");
      future.completeExceptionally(new IllegalStateException("Actor 已关闭"));
      return future;
    }
    final ActorEnvelope envelope = new ActorEnvelope();
    if (callable != null) {
      envelope.wrapCall(callable, future);
    } else {
      envelope.wrap(kind, action, future);
    }
    jobSubmitted();
    submitted.offer(envelope);
    wakeSignal();
    return future;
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
    fastLane.addLast(envelope);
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
    fastLane.addLast(envelope);
  }

  /** 无返回值提交（fire-and-forget） */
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
    wakeSignal();
  }

  /** runUntilDone 的重复提交（owner） */
  public void repeatInternal(final ActorEnvelope envelope) {
    fastLane.addLast(envelope);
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
    final FutureSlot slot = new FutureSlot(future, (BiConsumer<Object, Throwable>) consumer);
    addSubscription(slot);
    future.onComplete((ignoredV, ignoredE) -> enqueueReady(slot), Runnable::run);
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

  private void enqueueReady(final SubscriptionSlot slot) {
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
        ActorEnvelope queued;
        while ((queued = submitted.poll()) != null) {
          failEnvelope(queued, new IllegalStateException("Actor 已关闭"));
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
      while ((envelope = fastLane.poll()) != null) {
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

  /** 单次排空时间片上限（4ms）：每 4 条检查一次时钟，防止重任务跑满 256 条拉高同池心跳与定时器的尾延迟。 */
  private static final long DRAIN_DEADLINE_NANOS = 4_000_000L;

  private static final int DRAIN_DEADLINE_CHECK_MASK = 3;

  private enum YieldReason {
    BUDGET,
    DEADLINE
  }

  /** 排空执行循环：fastLane 优先 → submitted FIFO → 订阅轮询（带双向公平闸门与时间片上限）；全空后推进相位并收尾，让位时不推进相位。 */
  public void drain() {
    final long drainStartNanos = System.nanoTime();
    YieldReason yieldReason = null;
    inDrainLoop = true;
    try {
      int executed = 0;
      int fastStreak = 0;
      int envelopeStreak = 0;
      boolean preferOther = false;
      while (true) {
        if (phase == Phases.STARTING && fastLane.isEmpty() && readySubscriptions.isEmpty()) {
          // 启动期 fastLane 与订阅均已排空即先行推进至 STARTED，防止外部任务抢跑在 onActorStarted 之前
          inDrainLoop = false;
          advancePhase();
          inDrainLoop = true;
          // 复位 STARTING 期间累积的连续消费计数，避免下一轮循环优先切 submitted 抢跑在 onActorStarted 之前
          fastStreak = 0;
          envelopeStreak = 0;
          preferOther = false;
          continue;
        }
        // 1. 订阅防饿死闸门：无论 fastLane 还是 submitted 连续消费达到上限，强制轮询一次就绪订阅
        //    （不复位 fastStreak，防止 fastLane 与 readySubscriptions 同时洪泛时饿死 submitted）
        if (envelopeStreak >= ENVELOPE_FAIR_STREAK) {
          envelopeStreak = 0;
          final int fairSubResult = pollOneReadySubscription();
          if (fairSubResult < 0) {
            return;
          }
          if (fairSubResult > 0) {
            preferOther = false;
            yieldReason = checkYield(++executed, drainStartNanos);
            if (yieldReason != null) {
              break;
            }
            continue;
          }
        }
        // 2. fastLane 防饿死外部队列：连续消费达上限或 REPEAT 主动让步时，非 STARTING 期优先切 submitted
        ActorEnvelope envelope = null;
        if (phase != Phases.STARTING && (preferOther || fastStreak >= ENVELOPE_FAIR_STREAK)) {
          preferOther = false;
          envelope = submitted.poll();
          if (envelope != null) {
            fastStreak = 0;
          } else {
            final int fairSubResult = pollOneReadySubscription();
            if (fairSubResult < 0) {
              return;
            }
            if (fairSubResult > 0) {
              fastStreak = 0;
              envelopeStreak = 0;
              yieldReason = checkYield(++executed, drainStartNanos);
              if (yieldReason != null) {
                break;
              }
              continue;
            }
          }
        }
        // 3. 常规优先级：fastLane → submitted（仅非 STARTING 期）→ readySubscriptions
        if (envelope == null) {
          envelope = fastLane.poll();
          if (envelope != null) {
            fastStreak++;
          } else if (phase != Phases.STARTING) {
            envelope = submitted.poll();
            fastStreak = 0;
          }
        }
        if (envelope != null) {
          if (phase.isTerminal() && envelope.getKind() != ActorEnvelope.Kind.LIFECYCLE) {
            // 关闭/失败窗口内漏过相位检查的提交（submitExternal 的相位检查与入队不原子，清理阶段的排空也可能先于入队）：
            // 终态后除收尾钩子（LIFECYCLE）外不再执行任何任务——否则动作会晚于 onActorClosed 执行，
            // 抛异常时还会把已 CLOSED 的 actor 翻成 FAILED。统一异常完成
            failEnvelope(envelope, new IllegalStateException("Actor 已关闭"));
            releaseIfDisposable(envelope);
            continue;
          }
          final ExecuteOutcome outcome = execute(envelope);
          if (outcome == ExecuteOutcome.FATAL) {
            return;
          }
          if (outcome == ExecuteOutcome.RETAINED) {
            preferOther = true;
          }
          if (outcome == ExecuteOutcome.EXECUTED) {
            countExecuted(envelope);
            // 主路径回池：信封仅在此处归还一次（REPEAT yield / CLOSE_REQUEST 由 ExecuteOutcome.RETAINED 排除）
            releaseSelf(envelope);
          }
          envelopeStreak++;
          yieldReason = checkYield(++executed, drainStartNanos);
          if (yieldReason != null) {
            // 预算或时间片让位：仍有工作时不推进相位，四态门直接重排并退出到 StealingRunner.runBody()
            break;
          }
          continue;
        }
        final int subResult = pollOneReadySubscription();
        if (subResult < 0) {
          return;
        }
        if (subResult > 0) {
          fastStreak = 0;
          envelopeStreak = 0;
          yieldReason = checkYield(++executed, drainStartNanos);
          if (yieldReason != null) {
            break;
          }
          continue;
        }
        break;
      }
      if (yieldReason != null && jobCounters != null) {
        if (yieldReason == YieldReason.BUDGET) {
          jobCounters.incDrainYieldedBudget();
        } else {
          jobCounters.incDrainYieldedDeadline();
        }
      }
      // 推进相位前复位：advancePhase 可能同步触发回调（如 startingFuture 完成）调 wakeSignal，
      // 此时须正常走门状态转换（RUNNING→RUNNING_NOTIFIED）以免 finishDrain 漏掉新唤醒
      inDrainLoop = false;
      if (yieldReason == null) {
        advancePhase();
      } else if (phase == Phases.STARTING && fastLane.isEmpty() && readySubscriptions.isEmpty()) {
        // STARTING 期间外部 submitted 持续涌入导致预算让位时，若 onActorStarting 及全部 fastLane 自提交任务
        // 与就绪订阅已排空，仍推进至 STARTED，避免 startingFuture 永不完成且启动期外部任务失败误杀 actor
        advancePhase();
      }
    } catch (final Throwable t) {
      // 在放开调度门之前处理逃逸异常（如 future 回调抛 Error），避免载体在无门状态下并发修改 cell 或误改他人门状态
      LOG.error("Actor '{}' 排空执行发生未捕获异常；将在释放调度门前转入 FAILED。", getName(), t);
      transitionFailed(t, null);
    } finally {
      inDrainLoop = false;
      flushExecutedJobs();
      if (jobCounters != null) {
        jobCounters.recordDrainDuration(System.nanoTime() - drainStartNanos);
      }
      // 任何退出路径（含死亡与未捕获 Error）都必须走休眠收尾：VirtualCarrier 以 终态+WAITING 判定退线程，
      // 跳过会令门停在 RUNNING、载体永久驻留
      finishDrain(yieldReason != null);
    }
  }

  private YieldReason checkYield(final int executed, final long drainStartNanos) {
    if (executed >= DRAIN_BUDGET) {
      return hasPendingWork() ? YieldReason.BUDGET : null;
    }
    if ((executed & DRAIN_DEADLINE_CHECK_MASK) == 0
        && System.nanoTime() - drainStartNanos >= DRAIN_DEADLINE_NANOS
        && hasPendingWork()) {
      return YieldReason.DEADLINE;
    }
    return null;
  }

  /**
   * 四态门收尾协议：有让位/队列非空/并发 {@code RUNNING_NOTIFIED} 时由门直接转 {@code WAKING_UP} 并路由入队； 否则原子 {@code
   * CAS(RUNNING→WAITING)} 安全休眠。
   */
  void finishDrain(final boolean yielded) {
    if (gate.trySleepOrRequeue(yielded || hasQueuedEnvelopes())) {
      routeSelf();
    }
  }

  /** 复查专用队列非空判断: fastLane/submitted/readySubscriptions 并发读不抛异常, 漏读路径必然伴随唤醒票。 */
  private boolean hasQueuedEnvelopes() {
    return !fastLane.isEmpty() || !submitted.isEmpty() || !readySubscriptions.isEmpty();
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

  private ExecuteOutcome execute(final ActorEnvelope envelope) {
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
            repeatInternal(envelope);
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

  private boolean handleFailure(final ActorEnvelope envelope, final Throwable t) {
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

  private void transitionFailed(final Throwable error, final ActorEnvelope current) {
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
    ActorEnvelope envelope;
    while ((envelope = fastLane.poll()) != null) {
      failEnvelope(envelope, error);
    }
    while ((envelope = submitted.poll()) != null) {
      failEnvelope(envelope, error);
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
  private void failEnvelopeIfPending(final ActorEnvelope envelope, final Throwable error) {
    final ActorFuture<Object> future = envelope.getFuture();
    if (future != null && !future.isDone()) {
      future.completeExceptionally(error);
    }
  }

  @SuppressWarnings("unchecked")
  private void completeEnvelope(final ActorEnvelope envelope, final Object result) {
    final ActorFuture<Object> future = envelope.getFuture();
    if (future != null) {
      future.complete(result);
    }
  }

  @SuppressWarnings("unchecked")
  private void failEnvelope(final ActorEnvelope envelope, final Throwable error) {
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
      ActorEnvelope envelope;
      while ((envelope = submitted.poll()) != null) {
        failEnvelope(envelope, new IllegalStateException("Actor 已关闭"));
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
   * 消费一条就绪订阅（O(1) 弹出 + O(1) 侵入式摘除，每条计 1 点 drain 预算）。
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
    final ActorEnvelope envelope = takeSelf();
    envelope.wrapSubscription(slot);
    final ExecuteOutcome outcome = execute(envelope);
    if (outcome == ExecuteOutcome.FATAL) {
      return -1;
    }
    if (outcome == ExecuteOutcome.EXECUTED) {
      countExecuted(envelope);
      releaseSelf(envelope);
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

  // ===== 指标 =====

  private void jobSubmitted() {
    if (pool != null && jobCounters != null) {
      jobCounters.incSubmitted();
    }
  }

  /** 生命周期/关闭信封不计入 job 执行指标；drain 内累计，退出前批量上报 */
  private void countExecuted(final ActorEnvelope envelope) {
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
  private void releaseIfDisposable(final ActorEnvelope envelope) {
    if (envelope.getKind() != ActorEnvelope.Kind.REPEAT
        && envelope.getKind() != ActorEnvelope.Kind.CLOSE_REQUEST) {
      releaseSelf(envelope);
    }
  }

  private void releaseSelf(final ActorEnvelope envelope) {
    envelope.reset();
    if (selfPool.size() < SELF_POOL_CAP) {
      selfPool.push(envelope);
    }
  }

  private void offerInternal(
      final ActorEnvelope.Kind kind, final Runnable action, final ActorFuture<?> future) {
    final ActorEnvelope envelope = takeSelf();
    envelope.wrap(kind, action, future);
    fastLane.addLast(envelope);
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
