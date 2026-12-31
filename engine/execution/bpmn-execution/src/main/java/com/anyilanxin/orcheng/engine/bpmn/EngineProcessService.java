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
package com.anyilanxin.orcheng.engine.bpmn;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorSchedulingService;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.actor.runtime.future.CompletableActorFuture;
import com.anyilanxin.orcheng.actor.scheduling.*;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel.DispatchPartitionRegistryClient;
import com.anyilanxin.orcheng.engine.bpmn.exception.EngineErrorHandleException;
import com.anyilanxin.orcheng.engine.bpmn.exception.EngineRollbackException;
import com.anyilanxin.orcheng.engine.bpmn.scheduling.BusinessCommandEnvelopeFactory;
import com.anyilanxin.orcheng.engine.bpmn.scheduling.EngineRegistryMetrics;
import com.anyilanxin.orcheng.engine.bpmn.scheduling.EngineTimerMetrics;
import com.anyilanxin.orcheng.eventlog.*;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.TypedRecordReader;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.partitionlifecycle.PartitionLifecycleRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryAppliers;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.RepositoryTransaction;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.modules.key.ImmutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.key.MutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.position.MutableProcessedPositionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.springframework.beans.factory.BeanFactory;

/**
 * 日志事件处理状态机
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class EngineProcessService extends Actor implements RecordAvailableListener {
  public static final Logger LOGGER = Loggers.SYSTEM_LOGGER;
  private static final int DEFAULT_MAX_BATCH = 100;

  /**
   * 单个 job 内最多处理的日志条目数。整个积压在调度器眼里只是一个信封（按信封计数的排空预算管不到它）， 追平/恢复期间的百万级积压会独占载体线程；到量后经 runBehind
   * 续跑，把线程让给已排队的控制指令与其他 actor。
   */
  private static final int MAX_ENTRIES_PER_JOB = 1000;

  /** 连续定时触发命令合批上限：仅合批 TIMER.TRIGGER（小批 6 条兼顾 Raft flush 降幅与 RocksDB 事务索引轻量，不拉大 CREATE 突发）。 */
  private static final int MAX_GROUP_COMMANDS = 6;

  private static final int MAX_GROUP_WRITE_ENTRIES = 260;
  private static final int MAX_GROUP_ARENA_BYTES = 256 * 1024;

  private static final class GroupItem {
    ValueLifeCycle lifeCycle;
    long key;
    long triggerDueDate;
  }

  private record GroupResult(int entriesConsumed, boolean rolledBackToSingleStep) {}

  private final GroupItem[] groupItems = new GroupItem[MAX_GROUP_COMMANDS];
  private int singleStepRemaining;

  private final EventLog logStream;
  private EventLogReader logStreamReader;
  private BatchEntryReader logStreamBatchReader;
  private EventLogWriter logStreamWriter;
  private boolean processing = false;
  private boolean checkersRecovered = false;
  private long processPosition = -1;
  private long lastTriggerDueDate = -1L;

  /** 冻结在途 future（数据手术窗口或 leader 转移窗口；null=未冻结） */
  private volatile CompletableActorFuture<Void> freezeFuture;

  /** 当前冻结的原因；只在 {@link #freezeFuture} 非 null 时有意义，与它一起读写 */
  private volatile FreezeReason freezeReason;

  /** closeAsync 已开始：之后不再接受新的冻结（leader 转移可能在退位的同一瞬间发起） */
  private volatile boolean closing;

  /** tryAppend 成功但本地 RocksDB 提交失败后置 true，立即停止继续消费避免主从状态分叉。 */
  private volatile boolean processingFailed;

  private volatile boolean drainAfterQuiesce;
  private volatile TimerScheduler.TimerHandle drainPollHandle;
  private final Object freezeLock = new Object();
  private static final long FREEZE_DRAIN_POLL_MS = 500;

  /** 冻结的原因。两种冻结都停掉分区全部外部写入，区别在持续多久、要不要留痕。 */
  private enum FreezeReason {
    /** 数据手术：持续分钟到小时，写持久标记，重启后凭标记重新进入 */
    DATA_SURGERY,
    /** leader 转移：秒级，纯内存状态，不写标记也不排干 */
    LEADERSHIP_TRANSFER
  }

  private MutableProcessedPositionRepository mutableProcessedPosition;
  private final CommandApiHandle commandApiHandle;
  private final RecordMetadata metadata = new RecordMetadata();
  private ImmutableKeyGeneratorRepository keyGenerator;
  private MutableKeyGeneratorRepository mutableKeyGenerator;
  private OrderedTimerScheduler<ValueLifeCycle> primaryScheduler;
  private final BusinessRepository repository;
  private RepositoryTransaction currentTransaction;
  private final BeanFactory beanFactory;
  private final RecordValueMapper recordValueMapper;
  private BpmnEngine bpmnEngine;
  private BatchProcessingCollect processingCollect;
  private final LogEventProcessors logEventProcessors;
  private final RaftPartitionShards partitionShards;
  private final PartitionId partitionId;
  private final TypedRecordReader initialCommand;
  private final InterPartitionCommandSender commandSender;
  private final int maxBatch;
  private final long timerCoalesceWindowMs;
  private LanePool<ValueLifeCycle> lanePool;
  private final BusinessRepositoryAppliers appliers;
  private final TransactionContext context;
  private final MeterRegistry meterRegistry;
  private final TimerClock clock;
  private final ActorSchedulingService actorSchedulingService;

  /** 流处理相位（执行门判据）：当前恒为 RUNNING；暂停/恢复能力落地时切换此值即可扣住定时任务。 */
  private final ExecutionPhase streamProcessorPhase = ExecutionPhase.RUNNING;

  private AsyncTimerRouter<ValueLifeCycle> scheduleService;
  private LogEventWriter logEventWriter;
  private SchedulerContext<ValueLifeCycle> schedulerContext;
  private PendingCommandRegistry.Stageable<ValueLifeCycle> pendingCommandRegistry;
  private final BusinessRepositoryFactory repositoryFactory;
  private final JobDeliveryPort jobDeliveryPort;
  private volatile ScheduledTasksHealthListener scheduledTasksHealthListener;

  /** 最近一次持久化快照对应的全局分发水位供应器（仅 1 分区安全 GC 使用，默认 0L 表示不裁剪）。 */
  private volatile LongSupplier persistedSnapshotDistSeqSupplier = () -> 0L;

  /** 本分区已提交的全局分发水位镜像（主引擎 actor 线程单写、Raft 快照线程只读，零跨线程仓储竞态）。 */
  private volatile long committedDistWatermark = 0L;

  /** 扩容追平在途 future（仅 1 分区使用，收到 PARTITION_SYNC_READY 发送回调后按新分区 id 完成）。 */
  private final Map<Integer, CompletableActorFuture<Void>> pendingScaleUpFutures =
      new ConcurrentHashMap<>();

  /** 缩容清理在途 future（PARTITION_REMOVED 提交后按被移除分区 id 完成）。 */
  private final Map<Integer, CompletableActorFuture<Void>> pendingRemoveFutures =
      new ConcurrentHashMap<>();

  /** 受管分区预登记在途 future（PARTITION_REGISTERED 提交后按跨重启单调唯一的 shard key 完成）。 */
  private final Map<Long, CompletableActorFuture<Void>> pendingRegisterFutures =
      new ConcurrentHashMap<>();

  /** 调度中心业务分区权威名单只读客户端（仅分区 1 由 broker 注入）。 */
  private volatile DispatchPartitionRegistryClient dispatchPartitionRegistryClient;

  public void setPersistedSnapshotDistSeqSupplier(final LongSupplier supplier) {
    persistedSnapshotDistSeqSupplier = supplier == null ? () -> 0L : supplier;
  }

  public void setDispatchPartitionRegistryClient(final DispatchPartitionRegistryClient client) {
    dispatchPartitionRegistryClient = client;
    if (logEventWriter != null) {
      logEventWriter.setDispatchPartitionRegistryClient(client);
    }
  }

  public long getCommittedDistWatermark() {
    return committedDistWatermark;
  }

  /** 注册定时任务健康上报（车道 actor 失败/恢复时回调）；由 broker 接线到分区健康面。 */
  public void setScheduledTasksHealthListener(final ScheduledTasksHealthListener listener) {
    scheduledTasksHealthListener = listener;
  }

  public EngineProcessService(
      final JobDeliveryPort jobDeliveryPort,
      final BeanFactory beanFactory,
      final EventLog logStream,
      final BusinessRepositoryFactory repositoryFactory,
      final CommandApiHandle commandApiHandle,
      final RaftPartitionShards partitionShards,
      final InterPartitionCommandSender commandSender,
      final MeterRegistry meterRegistry,
      final TimerClock clock,
      final ActorSchedulingService actorSchedulingService) {
    this(
        jobDeliveryPort,
        beanFactory,
        logStream,
        repositoryFactory,
        commandApiHandle,
        partitionShards,
        commandSender,
        meterRegistry,
        clock,
        actorSchedulingService,
        0L);
  }

  public EngineProcessService(
      final JobDeliveryPort jobDeliveryPort,
      final BeanFactory beanFactory,
      final EventLog logStream,
      final BusinessRepositoryFactory repositoryFactory,
      final CommandApiHandle commandApiHandle,
      final RaftPartitionShards partitionShards,
      final InterPartitionCommandSender commandSender,
      final MeterRegistry meterRegistry,
      final TimerClock clock,
      final ActorSchedulingService actorSchedulingService,
      final long timerCoalesceWindowMs) {
    this.partitionShards = partitionShards;
    partitionId = partitionShards.getPartitionId();
    initialCommand = new TypedRecordReader(partitionId.id());
    this.meterRegistry = meterRegistry;
    this.jobDeliveryPort = jobDeliveryPort;
    this.commandSender = commandSender;
    this.actorSchedulingService = actorSchedulingService;
    this.clock = clock;
    this.repositoryFactory = repositoryFactory;
    recordValueMapper = DefaultRecordValueMapper.getInstance();
    this.beanFactory = beanFactory;
    this.logStream = logStream;
    repository = this.repositoryFactory.create();
    context = repository.getContext();
    appliers = repository.getAppliers();
    this.commandApiHandle = commandApiHandle;
    logEventProcessors = new LogEventProcessors();
    maxBatch = DEFAULT_MAX_BATCH;
    this.timerCoalesceWindowMs = timerCoalesceWindowMs;
    for (int i = 0; i < MAX_GROUP_COMMANDS; i++) {
      groupItems[i] = new GroupItem();
    }
  }

  @Override
  protected void onActorStarting() {
    logStreamReader = logStream.newReader();
    logStreamBatchReader = logStream.newBatchReader();
    logStreamWriter = logStream.newWriter();
    initScheduled();
    initProcessPosition();
  }

  private void initScheduled() {
    // Timer TRIGGER 与 Job TIME_OUT 都在扫描到处理完成之间去重；处理结束由主 actor 释放。
    final var metrics = EngineTimerMetrics.of(meterRegistry, partitionId.id());
    pendingCommandRegistry =
        BoundedPendingCommandRegistry.<ValueLifeCycle>forIntents(
            new EngineRegistryMetrics(meterRegistry, partitionId.id()),
            JobLifeCycle.TIME_OUT,
            TimerLifeCycle.TRIGGER);

    // 相位判据仅 RUNNING 放行; 当前恒为 RUNNING, 暂停能力落地时切 streamProcessorPhase 即生效;
    // 中止判据恒 false: 定时任务的关闭权威在各 checker 的 onClose(句柄取消+任务自查), 调度器层不做兜底;
    // 定时任务统一经车道 actor 执行, 与主处理隔离; 周期扫描只作时钟校正兜底, 到点执行由调度器为队首补的一次性唤醒保证
    final var schedulerFactory =
        new TimerSchedulerFactory<ValueLifeCycle>(
            () -> streamProcessorPhase,
            () -> false,
            logStream::newWriter,
            pendingCommandRegistry,
            new BusinessCommandEnvelopeFactory(),
            clock,
            Duration.ofMillis(250),
            metrics,
            Loggers.ENGINE_LOGGER);

    primaryScheduler = schedulerFactory.create();
    lanePool = new LanePool(actorSchedulingService, schedulerFactory, partitionId.id());
    // 车道失败自愈: 池内原子重建失败车道; 失败即上报不健康, 重建完成后重振全部 checker 并恢复健康
    lanePool.setFailureListener(
        new LaneFailureListener() {
          @Override
          public void onLaneFailed(final ExecutionLane lane) {
            LOGGER.error(
                "Scheduling lane actor failed; timers on it stall until rebuilt. [lane: {}, partition: {}]",
                lane,
                partitionId);
            final var listener = scheduledTasksHealthListener;
            if (listener != null) {
              listener.onScheduledTasksHealth(false, "lane actor failed: " + lane);
            }
          }

          @Override
          public void onLaneRecovered(final ExecutionLane lane) {
            LOGGER.info(
                "Scheduling lane actor rebuilt; rearming checkers. [lane: {}, partition: {}]",
                lane,
                partitionId);
            actor.run(() -> {
              if (isFrozen()) {
                LOGGER.info(
                    "Partition {} is frozen; skipping checker rearm after lane recovery.",
                    partitionId);
                return;
              }
              logEventWriter.schedulerCheckerAwares().forEach(SchedulerCheckerAware::rearm);
            });
            final var listener = scheduledTasksHealthListener;
            if (listener != null) {
              listener.onScheduledTasksHealth(true, "lane actor rebuilt: " + lane);
            }
          }
        });
    // alwaysAsync 形态(沿用历史命名): 所有调度任务经车道执行, 主 actor 零调度负载
    scheduleService = AsyncTimerRouter.alwaysAsync(primaryScheduler, lanePool);
    schedulerContext = new SchedulerContext(scheduleService, partitionId.id(), clock);
  }

  private void initProcessPosition() {
    mutableProcessedPosition = repository.processedPositionRepository();
    keyGenerator = repository.keyGeneratorRepository();
    mutableKeyGenerator = repository.keyGeneratorRepository();
    processPosition = mutableProcessedPosition.getLastSuccessfulProcessedRecordPosition();
    final ProcessingCollectSupplier collectSupplier = new ProcessingCollectSupplier();
    logEventWriter =
        new LogEventWriter(
            repositoryFactory,
            clock,
            repository,
            collectSupplier,
            partitionShards,
            partitionId.id(),
            beanFactory,
            commandSender,
            jobDeliveryPort,
            meterRegistry,
            timerCoalesceWindowMs);
    logEventWriter.setDistributeLogGcAction(this::runDistributeLogGc);
    logEventWriter.setPartitionScaleUpCompletedCallback(this::onPartitionScaleUpCompleted);
    logEventWriter.setPartitionRemovedCallback(this::onPartitionRemoved);
    logEventWriter.setPartitionsRegisteredCallback(this::onPartitionsRegistered);
    logEventWriter.setDispatchPartitionRegistryClient(dispatchPartitionRegistryClient);
    logEventWriter.setReconcileSupport(
        actor::submit,
        () -> repository.distributeParallelRepository().getReadyManagedPartitionIds(),
        () -> repository.distributeParallelRepository().getAllRecordedPartitionIds(),
        this::registerDistributionPartitions,
        this::removeDistributionPartition);

    bpmnEngine =
        new BpmnEngine(
            logEventProcessors,
            repository,
            partitionShards,
            beanFactory,
            commandSender,
            meterRegistry,
            logEventWriter,
            collectSupplier);
    processingCollect = new BatchProcessingCollect(commandApiHandle, appliers, partitionId.id());
    logStreamBatchReader.seekToNextBatch(processPosition);
  }

  @Override
  protected void onActorStarted() {
    startProcessing();
  }

  private void startProcessing() {
    final ActorFuture<Void> future = actor.createFuture();
    recover(future);
    future.onComplete((_, throwable) -> {
      if (throwable != null) {
        LOGGER.error("Failed to recover engine state [partition: {}]", partitionId, throwable);
        final var listener = scheduledTasksHealthListener;
        if (listener != null) {
          listener.onScheduledTasksHealth(false, "engine recovery failed: " + throwable);
        }
        actor.fail(throwable);
        return;
      }
      // 调度器 attach(绑定 owner)必须发生在 STARTED 相位(STARTING 相位的投递不保证执行, 见调度器文档)
      primaryScheduler.attach(actor);
      lanePool
          .launch(actor)
          .onComplete(
              (ignored, error) -> {
                if (error != null) {
                  LOGGER.error(
                      "Failed to launch scheduling lane pool [partition: {}]", partitionId, error);
                  final var listener = scheduledTasksHealthListener;
                  if (listener != null) {
                    listener.onScheduledTasksHealth(
                        false, "scheduling lane pool launch failed: " + error);
                  }
                  actor.fail(error);
                  return;
                }
                final Boolean frozenDrain = repository.frozenStateRepository().frozenMarker();
                logStreamReader.seekToNextEntry(processPosition);
                processing(frozenDrain != null);
                if (frozenDrain != null) {
                  LOGGER.info(
                      "Partition {} recovering frozen state from marker (drain={})",
                      partitionId,
                      frozenDrain);
                  freezeAndDrain(frozenDrain);
                }
              },
              actor);
    });
  }

  /**
   * 冻结标记恢复：broker 手术中重启后内存冻结态丢失，凭 PARTITION_STATE 标记重入冻结窗口（含两段排水重走）—— 手术的后续明细 （合并/拆分/删除）经
   * restartExecution 重放到达时分区已重新静止，窗口不破防（03 号文档 §3.2）。
   */
  private void recoverFrozenMarker() {
    final Boolean frozenDrain = repository.frozenStateRepository().frozenMarker();
    if (frozenDrain != null) {
      LOGGER.info(
          "Partition {} recovering frozen state from marker (drain={})", partitionId, frozenDrain);
      freezeAndDrain(frozenDrain);
    }
  }

  private void recover(final ActorFuture<Void> future) {
    final long lastCommittedPosition = logStream.getLastCommittedPosition();
    LOGGER.info(
        "Log replay starting from processed position {} to last committed position {} [partition:"
            + " {}]",
        processPosition,
        lastCommittedPosition,
        partitionId);
    final long startTime = clock.millis();
    int replayedBatches = 0;
    try {
      while (logStreamBatchReader.hasNext()) {
        final BatchEntryReader.Batch batch = logStreamBatchReader.next();
        replayedBatches++;
        final boolean b = processReplayEvent(batch, lastCommittedPosition);
        if (!b) {
          break;
        }
      }
    } catch (final Exception e) {
      // 回放失败必须让恢复失败，伪装成功会让分区带残缺状态继续服务
      future.completeExceptionally(e);
      return;
    } finally {
      logStreamBatchReader.close();
    }
    LOGGER.info(
        "Log replay finished at position {} with {} batches, took {} ms [partition: {}]",
        processPosition,
        replayedBatches,
        clock.millis() - startTime,
        partitionId);
    committedDistWatermark = repository.distributeParallelRepository().getLastAppliedDistSeq();
    future.complete(null);
  }

  boolean processReplayEvent(final BatchEntryReader.Batch batch, final long lastCommittedPosition)
      throws Exception {
    final AtomicBoolean continueProcess = new AtomicBoolean(false);
    currentTransaction = context.getCurrentTransaction();
    currentTransaction.run(() -> {
      while (batch.hasNext()) {
        final LoggedEntry loggedEvent = batch.next();
        metadata.reset();
        loggedEvent.readMetadata(metadata);
        final ValueType valueType = metadata.getValueType();
        final ValueLifeCycle lifeCycle = metadata.getLifeCycle();
        final RecordType recordType = metadata.getRecordType();
        final long key = loggedEvent.getKey();
        if (recordType == RecordType.EVENT) {
          final UnifiedRecordValue recordValue = recordValueMapper.getCacheValueForRead(lifeCycle);
          loggedEvent.readValue(recordValue);
          appliers.applyState(key, valueType, lifeCycle, recordValue);
        }
        processPosition = loggedEvent.getPosition();
        continueProcess.set(lastCommittedPosition > processPosition);
        mutableKeyGenerator.setKeyIfHigher(key);
      }
      mutableProcessedPosition.markAsProcessed(processPosition);
    });
    currentTransaction.commit();
    currentTransaction = null;
    return continueProcess.get();
  }

  private void processing(final boolean startFrozen) {
    logStream.registerRecordAvailableListener(this);
    actor.submit(this::processNextEvent);
    if (!startFrozen) {
      checkersRecovered = true;
      actor.run(() ->
          logEventWriter
              .schedulerCheckerAwares()
              .forEach(v -> {
                v.onRecovered(schedulerContext);
              }));
    }
  }

  /**
   * 异步关闭：先经各 checker 的 onClose 取消定时任务并回滚在途事务，随后在引擎 actor 上关闭车道池与主调度器。
   *
   * <p>返回的 future 完成即本引擎不再执行任何定时任务（含飞行中任务）——关闭链必须等它完成后再放行后续步骤关闭 RocksDB，否则跨越关库窗口的定时任务会撞上已关闭的存储。
   */
  @Override
  public ActorFuture<Void> closeAsync() {
    closing = true;
    logStream.removeRecordAvailableListener(this);
    if (lanePool == null) {
      return actor.close();
    }
    final CompletableActorFuture<Void> drained = new CompletableActorFuture<>();
    actor
        .run(() -> {
          if (logEventWriter != null) {
            logEventWriter.schedulerCheckerAwares().forEach(SchedulerCheckerAware::onClose);
          }
          pendingScaleUpFutures.forEach((scaledId, scaleUpFuture) -> {
            if (!scaleUpFuture.isDone()) {
              scaleUpFuture.completeExceptionally(
                  new IllegalStateException(
                      "partition "
                          + partitionId
                          + " closed before scaling up partition "
                          + scaledId));
            }
          });
          pendingScaleUpFutures.clear();
          pendingRemoveFutures.forEach((removedId, removeFuture) -> {
            if (!removeFuture.isDone()) {
              removeFuture.completeExceptionally(
                  new IllegalStateException(
                      "partition "
                          + partitionId
                          + " closed before removing partition "
                          + removedId));
            }
          });
          pendingRemoveFutures.clear();
          pendingRegisterFutures.forEach((reqKey, registerFuture) -> {
            if (!registerFuture.isDone()) {
              registerFuture.completeExceptionally(
                  new IllegalStateException(
                      "partition "
                          + partitionId
                          + " closed before registering partitions (key="
                          + reqKey
                          + ")"));
            }
          });
          pendingRegisterFutures.clear();
          if (currentTransaction != null) {
            try {
              currentTransaction.rollback();
            } catch (final Exception e) {
              LOGGER.warn("Failed to rollback active transaction during close", e);
            } finally {
              currentTransaction = null;
            }
          }
          // 转移冻结只在本任期内有效：转移成功时老 leader 直接退位、没有人来解冻，随引擎关闭一并解除
          final CompletableActorFuture<Void> transferFreeze;
          synchronized (freezeLock) {
            if (freezeFuture != null && freezeReason == FreezeReason.LEADERSHIP_TRANSFER) {
              transferFreeze = freezeFuture;
              freezeFuture = null;
              freezeReason = null;
              drainAfterQuiesce = false;
            } else {
              transferFreeze = null;
            }
          }
          if (transferFreeze != null) {
            // 已静止的冻结 future 已经正常完成，只有还在等静止的才需要以失败完结
            if (!transferFreeze.isDone()) {
              transferFreeze.completeExceptionally(
                  new IllegalStateException(
                      "partition "
                          + partitionId
                          + " closed while frozen for a leadership transfer"));
            }
            if (logStreamWriter != null) {
              logStreamWriter.unfreeze();
            }
          }
          if (logStreamWriter != null) {
            logStreamWriter.close();
          }
          if (logStreamReader != null) {
            logStreamReader.close();
          }
          lanePool
              .shutdown(actor)
              .onComplete((ignored, error) -> {
                primaryScheduler.close();
                // 必须显式指定 INLINE_EXECUTOR，避免在自身 actor 线程内将 closeFuture 订阅注册回本 actor
                actor
                    .close()
                    .onComplete(
                        (cIgnored, cError) -> {
                          final Throwable failure = error != null ? error : cError;
                          if (failure != null) {
                            drained.completeExceptionally(failure);
                          } else {
                            drained.complete(null);
                          }
                        },
                        CompletableActorFuture.INLINE_EXECUTOR);
              });
        })
        .onComplete(
            (ignored, runError) -> {
              if (runError != null && !drained.isDone()) {
                drained.completeExceptionally(runError);
              }
            },
            CompletableActorFuture.INLINE_EXECUTOR);
    return drained;
  }

  /**
   * 冻结并排干（数据手术前置，幂等）：冻结写入（仅放行引擎处理写入与内部补写）→ 暂停全部内部触发（checker 家族）→ 等处理追平日志已定序水位（final 确定）→ {@code
   * drain=true} 时等全部 sink 确认位追平 final。
   *
   * <p>幂等契约：冻结期间重复调用（看门狗重发）返回同一在途 future。完成回调运行于完成方线程（引擎 actor 或 排水轮询车道），调用方如需回写自身 actor 状态须自行提交回目标
   * actor。
   *
   * <p>与 leader 转移冻结（{@link #freezeForLeadershipTransfer}）互斥：转移冻结进行中时立即失败。
   */
  public ActorFuture<Void> freezeAndDrain(final boolean drain) {
    synchronized (freezeLock) {
      final CompletableActorFuture<Void> existing = freezeFuture;
      if (existing != null) {
        // 看门狗重发复用在途的手术冻结；在途的是 leader 转移冻结，立即失败走手术自己的重试链
        return freezeReason == FreezeReason.DATA_SURGERY
            ? existing
            : CompletableActorFuture.completedExceptionally(
                new IllegalStateException(
                    "partition " + partitionId + " is frozen for a leadership transfer"));
      }
      final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
      // 在锁内登记冻结：等 actor 任务执行时才登记的话，本方法返回后、任务执行前，并发的另一次冻结看不到它在途
      reserveFreeze(future, FreezeReason.DATA_SURGERY, drain);
      queueFreeze(future, FreezeReason.DATA_SURGERY, drain);
      return future;
    }
  }

  /**
   * 为 leader 转移冻结写入：冻结全部外部写入、暂停内部触发，等引擎静止——冻结之前收下的命令到此全部处理并应答完毕，日志头不再移动。
   *
   * <p>与数据手术冻结互斥：任一种冻结已在进行都立即失败。返回的 future 在引擎静止时完成。
   */
  public ActorFuture<Void> freezeForLeadershipTransfer() {
    synchronized (freezeLock) {
      final CompletableActorFuture<Void> existing = freezeFuture;
      if (existing != null) {
        return CompletableActorFuture.completedExceptionally(
            new IllegalStateException(
                "partition " + partitionId + " is already frozen for " + freezeReason));
      }
      final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
      reserveFreeze(future, FreezeReason.LEADERSHIP_TRANSFER, false);
      queueFreeze(future, FreezeReason.LEADERSHIP_TRANSFER, false);
      return future;
    }
  }

  /** 解除冻结（数据手术收尾，幂等）：取消排干轮询、恢复内部触发、恢复全部写入； 未排干即解冻按失败完成冻结 future（调用方据此走失败 ack 重试）。 */
  public ActorFuture<Void> resumeFromFreeze() {
    final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
    actor.run(() -> {
      synchronized (freezeLock) {
        if (freezeFuture != null && freezeReason == FreezeReason.LEADERSHIP_TRANSFER) {
          // 手术收尾不能解开转移冻结：转移暂停期间 Raft 层要求分区零追加
          future.completeExceptionally(
              new IllegalStateException(
                  "partition " + partitionId + " is frozen for a leadership transfer"));
          return;
        }
      }
      // 先清标记再开闸：中途崩溃重启会凭残留标记重新冻结——保守方向无害（未冻当已冻只多等一次排干）
      repository.frozenStateRepository().clearFrozen();
      liftFreeze();
      LOGGER.info("Partition {} resumed from freeze", partitionId);
      future.complete(null);
    });
    return future;
  }

  /** 解除 leader 转移冻结（幂等）：没有转移冻结时什么都不做，数据手术冻结不受影响。 */
  public ActorFuture<Void> unfreezeFromLeadershipTransfer() {
    final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
    actor.run(() -> {
      final boolean shouldUnfreeze;
      synchronized (freezeLock) {
        shouldUnfreeze =
            !closing && freezeFuture != null && freezeReason == FreezeReason.LEADERSHIP_TRANSFER;
      }
      if (shouldUnfreeze) {
        liftFreeze();
        LOGGER.info("Partition {} unfrozen after leadership transfer", partitionId);
      }
      future.complete(null);
    });
    return future;
  }

  /** 当前是否处于冻结窗口（数据手术或 leader 转移，含排干等待中） */
  public boolean isFrozen() {
    synchronized (freezeLock) {
      return freezeFuture != null;
    }
  }

  /** 是否因数据手术处于冻结窗口（含排干等待中）。leader 转移冻结不算。 */
  public boolean isFrozenForDataSurgery() {
    synchronized (freezeLock) {
      return freezeFuture != null && freezeReason == FreezeReason.DATA_SURGERY;
    }
  }

  /**
   * 数据手术冻结是否已落定：冻结 future 已完成（引擎静止、drain=true 时排干完毕），冻结仍在生效等待 RESUME。 未冻结或在途排干（含重启恢复冻结的排干期）返回
   * false——调用方据此区分"再等终态 ack"与"冻结前置条件已满足"。
   */
  public boolean isFreezeSettled() {
    synchronized (freezeLock) {
      return freezeFuture != null && freezeFuture.isDone();
    }
  }

  /** 冻结排干剩余量（final − 全部 sink 最低确认位）；未冻结或不排干返回 -1，已静止待排干为非负 */
  public long freezeRemaining() {
    synchronized (freezeLock) {
      if (freezeFuture == null || !drainAfterQuiesce) {
        return -1;
      }
    }
    final long lastWritten =
        Math.max(logStream.getLastWrittenPosition(), logStream.getLastCommittedPosition());
    return lastWritten < 1 ? 0 : lastWritten - sinkLowestPosition();
  }

  /** 登记一次冻结（持有 freezeLock）：此后对外的查询都能看到分区已冻结，实际生效在引擎 actor 上完成。 */
  private void reserveFreeze(
      final CompletableActorFuture<Void> future, final FreezeReason reason, final boolean drain) {
    freezeFuture = future;
    freezeReason = reason;
    drainAfterQuiesce = drain;
  }

  /** 撤回 {@link #reserveFreeze} 的登记：冻结没能生效，不能让分区看起来仍在冻结中。 */
  private void releaseFreezeReservation(final CompletableActorFuture<Void> future) {
    synchronized (freezeLock) {
      if (freezeFuture == future) {
        freezeFuture = null;
        freezeReason = null;
        drainAfterQuiesce = false;
      }
    }
  }

  /** 到引擎 actor 上让已登记的冻结生效；引擎没在服务（未启动完成或已在关闭）则撤回登记并以失败完结。 */
  private void queueFreeze(
      final CompletableActorFuture<Void> future, final FreezeReason reason, final boolean drain) {
    actor.run(() -> {
      final boolean notServing;
      synchronized (freezeLock) {
        if (freezeFuture != future) {
          return;
        }
        notServing = logStreamReader == null || closing;
        if (notServing) {
          freezeFuture = null;
          freezeReason = null;
          drainAfterQuiesce = false;
        }
      }
      if (notServing) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition " + partitionId + " is not serving; cannot freeze"));
        return;
      }
      applyFreeze(reason, drain);
    });
  }

  /** 冻结生效（引擎 actor 上）：冻结全部外部写入、暂停内部触发，随后开始等静止。冻结已由调用方登记。 */
  private void applyFreeze(final FreezeReason reason, final boolean drain) {
    logStreamWriter.freeze();
    if (reason == FreezeReason.DATA_SURGERY) {
      // 只有手术写标记：它用来在重启后重新进入冻结；转移是秒级的内存状态，写了标记节点下次当上 leader 时会被错误冻结
      repository.frozenStateRepository().markFrozen(drain);
    }
    logEventWriter.schedulerCheckerAwares().forEach(SchedulerCheckerAware::onPaused);
    LOGGER.info("Partition {} frozen ({}), waiting quiesce", partitionId, reason);
    checkQuiesced();
  }

  /** 解除冻结（引擎 actor 上）：取消排干轮询、恢复内部触发与全部写入；没等到排干或静止的冻结 future 以失败完结。持久标记由调用方负责。 */
  private void liftFreeze() {
    cancelDrainPoll();
    final CompletableActorFuture<Void> freezing;
    synchronized (freezeLock) {
      freezing = freezeFuture;
      freezeFuture = null;
      freezeReason = null;
      drainAfterQuiesce = false;
    }
    if (freezing == null) {
      return;
    }
    if (!freezing.isDone()) {
      freezing.completeExceptionally(
          new IllegalStateException("partition " + partitionId + " resumed before drained"));
    }
    if (!checkersRecovered) {
      checkersRecovered = true;
      logEventWriter.schedulerCheckerAwares().forEach(v -> v.onRecovered(schedulerContext));
    } else {
      logEventWriter.schedulerCheckerAwares().forEach(SchedulerCheckerAware::onResumed);
    }
    logStreamWriter.unfreeze();
  }

  private void cancelDrainPoll() {
    final TimerScheduler.TimerHandle handle = drainPollHandle;
    drainPollHandle = null;
    if (handle != null) {
      handle.cancel();
    }
  }

  /** 引擎静止判定（引擎 actor 上调用）：无在途处理、无待消费条目、处理位追平已定序水位（自写未提交的尾巴由 lastWritten 挡住，不会误判静止）。 */
  private void checkQuiesced() {
    final CompletableActorFuture<Void> future;
    final boolean drain;
    synchronized (freezeLock) {
      future = freezeFuture;
      drain = drainAfterQuiesce;
    }
    if (future == null || future.isDone()) {
      return;
    }
    if (processing || logStreamReader == null || logStreamReader.hasNext()) {
      return;
    }
    final long lastWritten =
        Math.max(logStream.getLastWrittenPosition(), logStream.getLastCommittedPosition());
    if (lastWritten > 0 && processPosition < lastWritten) {
      return;
    }
    if (!drain) {
      future.complete(null);
      return;
    }
    // 第二段排水：等全部 sink 确认位追平 final（final<1 即空日志或无 sink 状态，视为已排干）
    if (lastWritten < 1 || sinkLowestPosition() >= lastWritten) {
      future.complete(null);
      return;
    }
    if (drainPollHandle == null) {
      drainPollHandle =
          primaryScheduler.scheduleEvery(
              java.time.Duration.ofMillis(FREEZE_DRAIN_POLL_MS),
              output -> {
                if (sinkLowestPosition() >= lastWritten) {
                  cancelDrainPoll();
                  final CompletableActorFuture<Void> draining;
                  synchronized (freezeLock) {
                    draining = freezeFuture;
                  }
                  if (draining != null) {
                    draining.complete(null);
                  }
                }
                return output.build();
              });
    }
  }

  /**
   * 仅 1 分区主处理事务内执行：按安全水位 {@code min(minManagedAcked, lastPersistedSnapshotDistSeq)} 发射 Raft 事件
   * 裁剪流水，确保 Leader 与全部 Follower 经 applier 确定性同步回收。
   */
  private void runDistributeLogGc() {
    if (partitionId.id() != Protocol.DEPLOYMENT_PARTITION) {
      return;
    }
    final long snapWm = persistedSnapshotDistSeqSupplier.getAsLong();
    if (snapWm <= 0L) {
      return;
    }
    final long safeWm = repository.distributeParallelRepository().computeSafeGcWatermark(snapWm);
    if (safeWm > 0L) {
      final DistributeParallelRecord gcRecord = new DistributeParallelRecord().setDistSeq(safeWm);
      logEventWriter.addEvent(0L, DistributeParallelLifeCycle.DISTRIBUTE_LOG_GC, -1L, gcRecord);
    }
  }

  /**
   * 扩容新分区生命周期追平（仅业务分区 1 Leader 调用，与 {@link #removeDistributionPartition} 对称）： 将 {@code
   * PARTITION_SCALE_UP(partitionId=scaledUpPartitionId, lastAppliedDistSeq=snapDistSeq)} 写入 1
   * 分区本地事件日志，待队空齐平并发送 {@code PARTITION_SYNC_READY} 后完成返回 future。
   */
  public ActorFuture<Void> scaleUpDistributionPartition(
      final int scaledUpPartitionId, final long snapDistSeq) {
    final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
    actor.submit(() -> {
      if (partitionId.id() != Protocol.DEPLOYMENT_PARTITION) {
        future.completeExceptionally(
            new IllegalStateException(
                "PARTITION_SCALE_UP must run on partition 1, got " + partitionId.id()));
        return;
      }
      if (closing) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is closing while scaling up partition " + scaledUpPartitionId));
        return;
      }
      if (isFrozen()) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is frozen while scaling up partition " + scaledUpPartitionId));
        return;
      }
      final CompletableActorFuture<Void> inFlight =
          pendingScaleUpFutures.putIfAbsent(scaledUpPartitionId, future);
      if (inFlight != null) {
        inFlight.onComplete((ignored, err) -> {
          if (err != null) {
            future.completeExceptionally(err);
          } else {
            future.complete(null);
          }
        });
        return;
      }
      final PartitionLifecycleRecord scaleUpCmd =
          new PartitionLifecycleRecord()
              .setPartitionId(scaledUpPartitionId)
              .setLastAppliedDistSeq(Math.max(0L, snapDistSeq));
      final RecordMetadata cmdMeta =
          new RecordMetadata()
              .recordType(RecordType.COMMAND)
              .valueType(ValueType.PARTITION_LIFECYCLE)
              .valueLifeCycle(PartitionLifecycleLifeCycle.PARTITION_SCALE_UP)
              .recordVersion(1)
              .brokerVersion(LogEventWriter.BROKER_VERSION)
              .batchOperationReference(-1)
              .operationReference(-1)
              .requestId(-1);
      final AppendResult result =
          logStreamWriter.tryAppend(
              WriteContext.INTERNAL,
              List.of(AppendEntry.of(scaledUpPartitionId, cmdMeta, scaleUpCmd)));
      if (!(result instanceof AppendResult.Appended)) {
        pendingScaleUpFutures.remove(scaledUpPartitionId, future);
        future.completeExceptionally(
            new IllegalStateException(
                "Failed to append PARTITION_SCALE_UP for partition "
                    + scaledUpPartitionId
                    + ": "
                    + result));
      }
    });
    return future;
  }

  private void onPartitionScaleUpCompleted(final int scaledUpPartitionId) {
    final CompletableActorFuture<Void> pending = pendingScaleUpFutures.remove(scaledUpPartitionId);
    if (pending != null && !pending.isDone()) {
      pending.complete(null);
    }
  }

  /**
   * 缩容移除分区分发清理（仅 1 分区 Leader 调用）：将 {@code PARTITION_REMOVE} 写入本分区事件日志， 待处理器提交 {@code
   * PARTITION_REMOVED} 后完成返回 future。
   */
  public ActorFuture<Void> removeDistributionPartition(final int removedPartitionId) {
    final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
    actor.submit(() -> {
      if (partitionId.id() != Protocol.DEPLOYMENT_PARTITION) {
        future.completeExceptionally(
            new IllegalStateException(
                "PARTITION_REMOVE must run on partition 1, got " + partitionId.id()));
        return;
      }
      if (closing) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is closing while removing partition " + removedPartitionId));
        return;
      }
      if (isFrozen()) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is frozen while removing partition " + removedPartitionId));
        return;
      }
      final CompletableActorFuture<Void> inFlight =
          pendingRemoveFutures.putIfAbsent(removedPartitionId, future);
      if (inFlight != null) {
        inFlight.onComplete((ignored, err) -> {
          if (err != null) {
            future.completeExceptionally(err);
          } else {
            future.complete(null);
          }
        });
        return;
      }
      final PartitionLifecycleRecord removeCmd =
          new PartitionLifecycleRecord().setPartitionId(removedPartitionId);
      final RecordMetadata cmdMeta =
          new RecordMetadata()
              .recordType(RecordType.COMMAND)
              .valueType(ValueType.PARTITION_LIFECYCLE)
              .valueLifeCycle(PartitionLifecycleLifeCycle.PARTITION_REMOVE)
              .recordVersion(1)
              .brokerVersion(LogEventWriter.BROKER_VERSION)
              .batchOperationReference(-1)
              .operationReference(-1)
              .requestId(-1);
      final AppendResult result =
          logStreamWriter.tryAppend(
              WriteContext.INTERNAL,
              List.of(AppendEntry.of(removedPartitionId, cmdMeta, removeCmd)));
      if (!(result instanceof AppendResult.Appended)) {
        pendingRemoveFutures.remove(removedPartitionId, future);
        future.completeExceptionally(
            new IllegalStateException(
                "Failed to append PARTITION_REMOVE for partition "
                    + removedPartitionId
                    + ": "
                    + result));
      }
    });
    return future;
  }

  private void onPartitionRemoved(final int removedPartitionId) {
    final CompletableActorFuture<Void> pending = pendingRemoveFutures.remove(removedPartitionId);
    if (pending != null && !pending.isDone()) {
      pending.complete(null);
    }
  }

  /**
   * 批量预登记受管业务分区（仅 1 分区 Leader 调用）：将 {@code PARTITION_REGISTER} 写入本分区事件日志， 待处理器提交 {@code
   * PARTITION_REGISTERED} 后完成返回 future。
   */
  public ActorFuture<Void> registerDistributionPartitions(final List<Integer> partitionIds) {
    return registerDistributionPartitions(partitionIds, false);
  }

  /**
   * 批量登记受管业务分区或扩容引导前预登记（仅 1 分区 Leader 调用）：{@code scaleUpPreRegister=true} 登记「存在即记账」并钉住 GC 下界，待
   * {@code PARTITION_SCALE_UP} 裁低推高并转正。
   */
  public ActorFuture<Void> registerDistributionPartitions(
      final List<Integer> partitionIds, final boolean scaleUpPreRegister) {
    final CompletableActorFuture<Void> future = new CompletableActorFuture<>();
    actor.submit(() -> {
      if (partitionId.id() != Protocol.DEPLOYMENT_PARTITION) {
        future.completeExceptionally(
            new IllegalStateException(
                "PARTITION_REGISTER must run on partition 1, got " + partitionId.id()));
        return;
      }
      if (closing) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is closing while registering partitions " + partitionIds));
        return;
      }
      if (isFrozen()) {
        future.completeExceptionally(
            new IllegalStateException(
                "partition 1 is frozen while registering partitions " + partitionIds));
        return;
      }
      final List<Integer> filtered =
          partitionIds == null
              ? List.of()
              : partitionIds.stream()
                  .filter(id -> id != null && id > 0 && id != Protocol.DEPLOYMENT_PARTITION)
                  .distinct()
                  .sorted()
                  .toList();
      if (filtered.isEmpty()) {
        future.complete(null);
        return;
      }
      final long requestKey = logEventWriter.nextShardKey();
      pendingRegisterFutures.put(requestKey, future);
      final PartitionLifecycleRecord registerCmd =
          new PartitionLifecycleRecord()
              .setPartitionIds(filtered)
              .setScaleUpPreRegister(scaleUpPreRegister);
      final RecordMetadata cmdMeta =
          new RecordMetadata()
              .recordType(RecordType.COMMAND)
              .valueType(ValueType.PARTITION_LIFECYCLE)
              .valueLifeCycle(PartitionLifecycleLifeCycle.PARTITION_REGISTER)
              .recordVersion(1)
              .brokerVersion(LogEventWriter.BROKER_VERSION)
              .batchOperationReference(-1)
              .operationReference(-1)
              .requestId(-1);
      final AppendResult result =
          logStreamWriter.tryAppend(
              WriteContext.INTERNAL, List.of(AppendEntry.of(requestKey, cmdMeta, registerCmd)));
      if (!(result instanceof AppendResult.Appended)) {
        pendingRegisterFutures.remove(requestKey, future);
        future.completeExceptionally(
            new IllegalStateException(
                "Failed to append PARTITION_REGISTER for partitions " + filtered + ": " + result));
      }
    });
    return future;
  }

  private void onPartitionsRegistered(final long requestKey) {
    final CompletableActorFuture<Void> pending = pendingRegisterFutures.remove(requestKey);
    if (pending != null && !pending.isDone()) {
      pending.complete(null);
    }
  }

  /** 全部 sink 最低确认位（repository 直读；未装配 sink 为 -1） */
  private long sinkLowestPosition() {
    return repository.sinkRepository().getLowestPosition();
  }

  private static boolean isGroupableCommand(final ValueLifeCycle lifeCycle) {
    return lifeCycle == TimerLifeCycle.TRIGGER;
  }

  void processNextEvent() {
    if (processing || processingFailed || !logStreamReader.hasNext()) {
      return;
    }
    boolean yielded = false;
    long lastFlowReportedPosition = processPosition;
    try {
      processing = true;
      int processedInJob = 0;
      while (logStreamReader.hasNext() && !processingFailed) {
        final LoggedEntry loggedEvent = logStreamReader.next();
        final long position = loggedEvent.getPosition();
        if (position > processPosition) {
          if (loggedEvent.isSkipProcessing()) {
            // 事件与已处理内部命令按 1 字节标志直接跳过，省去全量 RecordMetadata 反序列化
            processPosition = position;
          } else {
            metadata.reset();
            loggedEvent.readMetadata(metadata);
            final RecordType recordType = metadata.getRecordType();
            final long previousPosition = processPosition;
            if (recordType == RecordType.COMMAND || recordType == RecordType.COMMAND_API) {
              if (singleStepRemaining == 0 && isGroupableCommand(metadata.getLifeCycle())) {
                // 注意：EventLogReaderImpl.hasNext()/peekNext() 会复用并覆写唯一 LoggedEntry 视图，
                // 必须在 processEventGroup 内完整消费完当前条目后再调用 peekNext() 预读下一条！
                final GroupResult groupResult =
                    processEventGroup(
                        loggedEvent,
                        previousPosition,
                        Math.max(1, MAX_ENTRIES_PER_JOB - processedInJob));
                processedInJob += groupResult.entriesConsumed();
                if (processingFailed) {
                  processPosition = previousPosition;
                  break;
                }
                if (groupResult.rolledBackToSingleStep()) {
                  continue;
                }
              } else {
                if (singleStepRemaining > 0) {
                  singleStepRemaining--;
                }
                processPosition = position;
                boolean committed = false;
                final ValueLifeCycle lifeCycle = metadata.getLifeCycle();
                final long key = loggedEvent.getKey();
                lastTriggerDueDate = -1L;
                try {
                  committed = processEvent(loggedEvent);
                } finally {
                  // processEvent 返回时批次已提交或回滚；此刻才允许后续扫描重新触发同一 key。
                  // append 成功只代表定序，不能提前释放，否则下一轮会重复灌入相同调度命令。
                  pendingCommandRegistry.remove(lifeCycle, key);
                  if (lifeCycle == TimerLifeCycle.TRIGGER) {
                    logEventWriter
                        .timerChecker()
                        .onTimerProcessed(
                            key,
                            lastTriggerDueDate,
                            committed,
                            pendingCommandRegistry.size(TimerLifeCycle.TRIGGER));
                  }
                }
                if (processingFailed) {
                  processPosition = previousPosition;
                  break;
                }
              }
              if (processPosition > lastFlowReportedPosition) {
                logStream.getFlowControl().onProcessed(processPosition);
                lastFlowReportedPosition = processPosition;
              }
            } else {
              processPosition = position;
            }
          }
        }
        if (++processedInJob >= MAX_ENTRIES_PER_JOB && logStreamReader.hasNext()) {
          yielded = true;
          break;
        }
      }
      if (!processingFailed && processPosition > lastFlowReportedPosition) {
        logStream.getFlowControl().onProcessed(processPosition);
      }
    } finally {
      processing = false;
      checkQuiesced();
      if (!processingFailed) {
        if (yielded) {
          // 续跑排到外部队列尾部：已排队的控制指令与其他 actor 先得到执行
          actor.runBehind(this::processNextEvent);
        } else {
          actor.submit(this::processNextEvent);
        }
      }
    }
  }

  /**
   * 连续可合批业务命令组提交：把日志中已就绪的多条连续命令合并进单次 RocksDB 事务与单次 Raft {@code tryAppend/fsync}； 每条命令在调用 {@code
   * peekNext()} 前完整消费完当前 {@code LoggedEntry} 视图，杜绝 flyweight 覆写； 若在 {@code tryAppend}
   * 前任一条命令抛出回滚/异常，整组回滚并 seek 回起点交由主循环逐条安全重放。
   */
  private GroupResult processEventGroup(
      final LoggedEntry firstEntry, final long groupStartPrevPosition, final int entryBudget) {
    final long firstRequestId = metadata.getRequestId();
    final int[] groupCount = {0};
    final int[] extraEntries = {0};
    final long[] groupLastPos = {firstEntry.getPosition()};
    final boolean[] appended = {false};

    try (final var ignore = processingCollect) {
      currentTransaction = context.getCurrentTransaction();
      processingCollect.reset();
      try {
        currentTransaction.run(() -> {
          LoggedEntry current = firstEntry;
          while (true) {
            logEventWriter.behavior().variableBehavior().resetBatchCache();
            final ValueLifeCycle lifeCycle = metadata.getLifeCycle();
            final UnifiedRecordValue recordValue =
                recordValueMapper.getCacheValueForRead(lifeCycle);
            current.readValue(recordValue);
            final long triggerDueDate =
                (lifeCycle == TimerLifeCycle.TRIGGER
                        && recordValue
                            instanceof
                            final com.anyilanxin.orcheng.protocol.business.impl.record.command.timer
                                    .TimerEventRecord
                                timerRecord)
                    ? timerRecord.getDueDate()
                    : -1L;
            final GroupItem item = groupItems[groupCount[0]++];
            item.lifeCycle = lifeCycle;
            item.key = current.getKey();
            item.triggerDueDate = triggerDueDate;

            initialCommand.wrap(current, metadata, recordValue);
            processingCollect.startNextCommand(initialCommand);
            while (processingCollect.hasNext()) {
              final int processSize = processingCollect.processSize();
              final int stateSize = processingCollect.stateSize();
              if (processSize >= maxBatch || stateSize >= maxBatch) {
                break;
              }
              bpmnEngine.processEvent(processingCollect.next(), processingCollect);
            }
            final boolean commandOverflowed = processingCollect.finishCommand();
            groupLastPos[0] = current.getPosition();

            if (commandOverflowed
                || groupCount[0] >= MAX_GROUP_COMMANDS
                || processingCollect.writeSize() >= MAX_GROUP_WRITE_ENTRIES
                || processingCollect.arenaBytesUsed() >= MAX_GROUP_ARENA_BYTES
                || extraEntries[0] + 1 >= entryBudget) {
              break;
            }

            // 当前条目已完全消费，可安全调用 peekNext() 预览后续条目；遇非合批命令不调用 next()，原样留在游标中
            LoggedEntry nextCommand = null;
            while (true) {
              final LoggedEntry peeked = logStreamReader.peekNext();
              if (peeked == null) {
                break;
              }
              final long candPos = peeked.getPosition();
              if (candPos <= groupLastPos[0]) {
                logStreamReader.next();
                continue;
              }
              if (peeked.isSkipProcessing()) {
                logStreamReader.next();
                groupLastPos[0] = candPos;
                extraEntries[0]++;
                if (extraEntries[0] + 1 >= entryBudget) {
                  break;
                }
                continue;
              }
              metadata.reset();
              peeked.readMetadata(metadata);
              final RecordType candType = metadata.getRecordType();
              if (candType != RecordType.COMMAND && candType != RecordType.COMMAND_API) {
                logStreamReader.next();
                groupLastPos[0] = candPos;
                extraEntries[0]++;
                if (extraEntries[0] + 1 >= entryBudget) {
                  break;
                }
                continue;
              }
              if (isGroupableCommand(metadata.getLifeCycle())) {
                nextCommand = logStreamReader.next();
                extraEntries[0]++;
              }
              break;
            }
            if (nextCommand == null) {
              break;
            }
            current = nextCommand;
          }

          final List<AppendEntry> logAppendEntries = processingCollect.waitWrite();
          if (!logAppendEntries.isEmpty()) {
            final AppendResult result =
                logStreamWriter.tryAppend(
                    WriteContext.PROCESSING_RESULT, logAppendEntries, groupLastPos[0]);
            if (!(result instanceof AppendResult.Appended)) {
              throw new EngineErrorHandleException(
                  "Failed to append grouped processing batch at position "
                      + groupLastPos[0]
                      + ": "
                      + result);
            }
            appended[0] = true;
          }
          mutableProcessedPosition.markAsProcessed(groupLastPos[0]);
        });

        currentTransaction.commit();
        currentTransaction = null;
        processPosition = groupLastPos[0];
        processingCollect.sendResponse();
        final List<SideEffectProducer> sideEffectProducers = processingCollect.sideEffect();
        if (!sideEffectProducers.isEmpty()) {
          sideEffectProducers.forEach(SideEffectProducer::flush);
        }
        releaseGroupPending(groupCount[0], true);
        return new GroupResult(extraEntries[0], false);
      } catch (final EngineRollbackException rollbackException) {
        if (groupCount[0] == 1 && extraEntries[0] == 0) {
          if (currentTransaction != null) {
            try {
              processingCollect.sendResponse();
              currentTransaction.rollback();
            } catch (final Exception e) {
              throw new RuntimeException(e);
            }
            currentTransaction = null;
          }
          processPosition = groupLastPos[0];
          releaseGroupPending(1, false);
          return new GroupResult(0, false);
        }
        return rollbackGroupToSingleStep(rollbackException, groupStartPrevPosition, groupCount[0]);
      } catch (final EngineErrorHandleException errorHandleException) {
        if (appended[0]) {
          failPartitionAfterAppend(errorHandleException);
          releaseGroupPending(groupCount[0], false);
          return new GroupResult(extraEntries[0], false);
        }
        if (groupCount[0] == 1 && extraEntries[0] == 0) {
          LOGGER.error("引擎处理内部异常，回滚当前批次并回失败应答", errorHandleException);
          rollbackFailedBatch(firstRequestId, errorHandleException);
          processPosition = groupLastPos[0];
          releaseGroupPending(1, false);
          return new GroupResult(0, false);
        }
        return rollbackGroupToSingleStep(
            errorHandleException, groupStartPrevPosition, groupCount[0]);
      } catch (final Exception e) {
        if (appended[0]) {
          failPartitionAfterAppend(e);
          releaseGroupPending(groupCount[0], false);
          return new GroupResult(extraEntries[0], false);
        }
        if (groupCount[0] == 1 && extraEntries[0] == 0) {
          LOGGER.error("引擎处理未知异常，回滚当前批次并回失败应答", e);
          rollbackFailedBatch(firstRequestId, e);
          processPosition = groupLastPos[0];
          releaseGroupPending(1, false);
          return new GroupResult(0, false);
        }
        return rollbackGroupToSingleStep(e, groupStartPrevPosition, groupCount[0]);
      }
    }
  }

  private GroupResult rollbackGroupToSingleStep(
      final Exception cause, final long groupStartPrevPosition, final int count) {
    if (currentTransaction != null) {
      try {
        currentTransaction.rollback();
      } catch (final Exception rollbackErr) {
        cause.addSuppressed(rollbackErr);
        throw new RuntimeException(cause);
      } finally {
        currentTransaction = null;
      }
    }
    logStreamReader.seekToNextEntry(groupStartPrevPosition);
    processPosition = groupStartPrevPosition;
    singleStepRemaining = Math.max(1, count);
    return new GroupResult(0, true);
  }

  private void releaseGroupPending(final int count, final boolean committed) {
    for (int i = 0; i < count; i++) {
      final GroupItem item = groupItems[i];
      pendingCommandRegistry.remove(item.lifeCycle, item.key);
      if (item.lifeCycle == TimerLifeCycle.TRIGGER) {
        logEventWriter
            .timerChecker()
            .onTimerProcessed(
                item.key,
                item.triggerDueDate,
                committed,
                pendingCommandRegistry.size(TimerLifeCycle.TRIGGER));
      }
    }
  }

  /** 包可见单测入口：执行单条日志事件处理并追踪 tryAppend 后提交失败 fail-stop 语义。 */
  boolean processEvent(final LoggedEntry loggedEvent) {
    // 初始命令的请求 id 在批处理前留存：批次失败时用于失败应答闭环
    final long requestId = metadata.getRequestId();
    // 批次开始清空变量快照缓存：跨批次的仓储变更不进新批次
    logEventWriter.behavior().variableBehavior().resetBatchCache();
    final boolean[] appended = {false};
    try (final var ignore = processingCollect) {
      currentTransaction = context.getCurrentTransaction();
      try {
        currentTransaction.run(() -> {
          final ValueLifeCycle lifeCycle = metadata.getLifeCycle();
          final UnifiedRecordValue recordValue = recordValueMapper.getCacheValueForRead(lifeCycle);
          loggedEvent.readValue(recordValue);
          if (lifeCycle == TimerLifeCycle.TRIGGER
              && recordValue
                  instanceof
                  final com.anyilanxin.orcheng.protocol.business.impl.record.command.timer
                          .TimerEventRecord
                      timerRecord) {
            lastTriggerDueDate = timerRecord.getDueDate();
          }
          initialCommand.wrap(loggedEvent, metadata, recordValue);
          processingCollect.addInitCommand(initialCommand);
          while (processingCollect.hasNext()) {
            final int processSize = processingCollect.processSize();
            final int stateSize = processingCollect.stateSize();
            if (processSize >= maxBatch || stateSize >= maxBatch) {
              break;
            }
            bpmnEngine.processEvent(processingCollect.next(), processingCollect);
          }
          final List<AppendEntry> logAppendEntries = processingCollect.waitWrite();
          if (!logAppendEntries.isEmpty()) {
            final AppendResult result =
                logStreamWriter.tryAppend(
                    WriteContext.PROCESSING_RESULT, logAppendEntries, processPosition);
            if (!(result instanceof AppendResult.Appended)) {
              throw new EngineErrorHandleException(
                  "Failed to append processing batch at position "
                      + processPosition
                      + ": "
                      + result);
            }
            appended[0] = true;
          }
          mutableProcessedPosition.markAsProcessed(processPosition);
        });
        currentTransaction.commit();
        currentTransaction = null;
        if (metadata.getValueType() == ValueType.DISTRIBUTE_PARALLEL) {
          committedDistWatermark =
              repository.distributeParallelRepository().getLastAppliedDistSeq();
        }
        processingCollect.sendResponse();
        final List<SideEffectProducer> sideEffectProducers = processingCollect.sideEffect();
        if (!sideEffectProducers.isEmpty()) {
          sideEffectProducers.forEach(SideEffectProducer::flush);
        }
        return true;
      } catch (final EngineRollbackException rollbackException) {
        if (currentTransaction != null) {
          try {
            processingCollect.sendResponse();
            currentTransaction.rollback();
          } catch (final Exception e) {
            throw new RuntimeException(e);
          }
          currentTransaction = null;
        }
      } catch (final EngineErrorHandleException errorHandleException) {
        if (appended[0]) {
          failPartitionAfterAppend(errorHandleException);
          return false;
        }
        LOGGER.error("引擎处理内部异常，回滚当前批次并回失败应答", errorHandleException);
        rollbackFailedBatch(requestId, errorHandleException);
      } catch (final Exception e) {
        if (appended[0]) {
          failPartitionAfterAppend(e);
          return false;
        }
        LOGGER.error("引擎处理未知异常，回滚当前批次并回失败应答", e);
        rollbackFailedBatch(requestId, e);
      }
      return false;
    }
  }

  /**
   * tryAppend 已成功但 markAsProcessed/commit 失败：严禁静默回滚继续消费造成主从状态分叉， 立即置失败标记并触发 actor.fail 迫使分区卸任重启由
   * Raft 重放恢复一致性。
   */
  private void failPartitionAfterAppend(final Throwable error) {
    processingFailed = true;
    currentTransaction = null;
    LOGGER.error(
        "Batch already appended to Raft log but local commit failed; failing partition {} to"
            + " prevent state divergence",
        partitionId,
        error);
    final var listener = scheduledTasksHealthListener;
    if (listener != null) {
      listener.onScheduledTasksHealth(false, "commit failed after Raft append: " + error);
    }
    actor.fail(error);
  }

  /**
   * 批次处理失败收尾：回滚当前事务，并以失败应答闭环初始命令的请求（批次内半置的成功应答一并覆盖）。
   *
   * <p>事务不回滚会让事务上下文滞留在途状态，污染该分区后续所有批次；不回失败应答会让网关侧请求悬挂到超时。
   */
  private void rollbackFailedBatch(final long requestId, final Throwable error) {
    if (currentTransaction == null) {
      return;
    }
    processingCollect.adErrorResponse(
        requestId, -1, "Process command failed: " + error.getMessage());
    try {
      processingCollect.sendResponse();
      currentTransaction.rollback();
    } catch (final Exception e) {
      error.addSuppressed(e);
      throw new RuntimeException(e);
    } finally {
      currentTransaction = null;
    }
  }

  @Override
  public void onRecordAvailable() {
    actor.submit(this::processNextEvent);
  }
}
