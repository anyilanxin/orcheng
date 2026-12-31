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
package com.anyilanxin.orcheng.sink.rdbms;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.sink.api.RecordSink;
import com.anyilanxin.orcheng.sink.api.context.CancellableTask;
import com.anyilanxin.orcheng.sink.api.context.SinkContext;
import com.anyilanxin.orcheng.sink.api.context.SinkController;
import com.anyilanxin.orcheng.sink.rdbms.handler.ActivityInstanceRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.CompensationSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.ConditionalSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionDefinitionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionEvaluationRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.DecisionRequirementDefinitionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.HistoryCleanupRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.IncidentRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.JobBatchRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.JobRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.MessageSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.ProcessDefinitionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.ProcessInstanceRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.RecordModelHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.SignalSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.TemplateRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.TimerRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.UserTaskRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.VariableRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Database;
import com.anyilanxin.orcheng.sink.rdbms.mapper.Dialect;
import com.anyilanxin.orcheng.sink.rdbms.mapper.SinkMappers;
import com.anyilanxin.orcheng.sink.rdbms.model.SinkPositionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.BatchFlusher;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ibatis.session.SqlSession;
import org.slf4j.Logger;

/**
 * 把引擎事件流落到关系库的 {@link RecordSink} 实现。
 *
 * <p>写路径模型：记录按日志顺序到达本 sink 的单线程，转换层把每条记录翻译成表实体并进入 {@link ChangeBuffer}；缓冲按「主键」做终态折叠 （同窗口内同主键的
 * {@code INSERT+UPDATE} 直接合入 {@code INSERT}，连续 {@code UPDATE} 只保留最后一笔，重复 {@code INSERT}
 * 保留首次创建时间）；刷盘时按「阶段→表」归组并在单事务内以方言原生幂等 UPSERT 批量提交，成功后才向引擎确认位置。
 *
 * <p>默认启用双缓冲异步刷盘（{@code asyncFlush=true}）：前台 actor 线程持续填充 {@code activeBuffer}，达到阈值或定时到期时切换给
 * 专用后台单线程按序提交，最多 1 个在途批 + 1 个活跃批形成有界背压。任意批失败会保留失败快照并在后续记录入口重试，绝不跳过未落库窗口。
 *
 * <p>位置分两级：引擎侧确认位置只作压缩门槛与投递游标，仅承认框架实际投递过的确认；本 sink 在目标库维护自己的
 * 权威位置行（位置行与数据同事务提交），启动只读取用于跳过重放——低于位置行的记录直接跳过不落库，跳过窗口照常 确认让引擎位置追平。位置行不回推引擎：外部库可能跨数据世代（重建 data/
 * 等），回推会把投递游标推到日志之外。
 *
 * <p>配置项见 {@link RdbmsSinkSettings}；建表默认自动迁移。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RdbmsSink implements RecordSink {

  private static final String SINK_NAME = "rdbms";

  private RdbmsSinkSettings settings;
  private Database database;
  private BatchFlusher flusher;
  private ChangeBuffer buffer;
  private Map<ValueType, RecordModelHandler> routes;
  private SinkController controller;
  private CancellableTask flushTask;
  private ExecutorService flushExecutor;
  private CompletableFuture<Void> inFlight;
  private volatile ChangeBuffer failedBuffer;
  private volatile Throwable asyncFailure;
  private Logger log;
  private Timer flushTimer;
  private Counter flushFailures;
  private int partitionId = SinkContext.PARTITION_ID_UNSET;
  private final AtomicLong ackedPosition = new AtomicLong(-1L);
  private final AtomicLong ownPosition = new AtomicLong(-1L);

  @Override
  public void initialize(final SinkContext context) {
    settings = context.getConfiguration().createSettings(RdbmsSinkSettings.class);
    settings.validate();
    partitionId = context.getPartitionId();
    log = context.getLogger();
    flusher = new BatchFlusher();
    buffer = new ChangeBuffer();
    routes = defaultRoutes();
    context.setRecordMatcher(new RdbmsRecordMatcher());

    final var meters = context.getMeterRegistry();
    flushTimer =
        Timer.builder("orcheng.sink.rdbms.flush").description("flush duration").register(meters);
    flushFailures =
        Counter.builder("orcheng.sink.rdbms.flush.failures")
            .description("failed flush attempts")
            .register(meters);
    log.info(
        "Rdbms sink initialized against {} (asyncFlush={}, flushThreshold={})",
        settings.getUrl(),
        settings.isAsyncFlush(),
        settings.getFlushThreshold());
  }

  private void warnIfSuboptimalMysqlUrl(final String url, final Dialect dialect) {
    if (dialect != Dialect.MYSQL) {
      return;
    }
    if (!url.contains("rewriteBatchedStatements=true")) {
      log.warn(
          "MySQL JDBC url does not contain 'rewriteBatchedStatements=true'; batch writes will"
              + " degrade to row-by-row round trips");
    }
    if (url.contains("useServerPrepStmts=true")) {
      log.warn(
          "MySQL JDBC url sets 'useServerPrepStmts=true', which may prevent client-side batch"
              + " rewriting; consider 'useServerPrepStmts=false'");
    }
  }

  @Override
  public void start(final SinkController controller) {
    this.controller = controller;
    // 建池与 Liquibase 迁移延后至 start()，满足 RecordSink SPI 无重 IO initialize() 契约并兼容 DB 晚就绪重试（ENG-P2-43）
    if (database == null) {
      final var opened = Database.open(settings);
      try {
        if (settings.isAutoDdl()) {
          opened.migrate(settings);
        }
        database = opened;
      } catch (final RuntimeException e) {
        opened.close();
        throw e;
      }
      warnIfSuboptimalMysqlUrl(settings.getUrl(), database.dialect());
    }
    if (settings.isAsyncFlush()) {
      final int pid = partitionId;
      flushExecutor =
          Executors.newSingleThreadExecutor(runnable -> {
            final var thread = new Thread(runnable, "orcheng-rdbms-flush-p" + pid);
            thread.setDaemon(true);
            return thread;
          });
    }
    recoverOwnPosition();
    scheduleFlush();
  }

  @Override
  public void sink(final BusinessEventRecord<?> record) {
    // 若上一异步批失败，必须在接纳当前记录前严格按序重刷失败窗口，避免跳过未落库数据
    retryFailedBufferIfAny();

    final long position = record.getPosition();
    buffer.advancePosition(position);
    if (position <= ownPosition.get()) {
      // 低于权威位置的重放记录：数据已随位置行同事务落库，跳过转换；位置照常推进让确认追平
      return;
    }
    final var mapper = routes.get(record.getValueType());
    if (mapper != null && mapper.accepts(record.getValueState())) {
      mapper.transition(record, buffer);
    }
    if (buffer.size() >= settings.getFlushThreshold()) {
      // 背压：待写变更达到上限；异步模式下等待在途批完成后切换提交，同步模式下直接刷盘
      if (settings.isAsyncFlush()) {
        swapAndFlushAsync();
      } else {
        flush();
      }
    }
  }

  @Override
  public void pause() {
    if (flushTask != null) {
      flushTask.cancel();
      flushTask = null;
    }
    if (database != null && buffer != null) {
      flushQuietly("pause");
    }
  }

  @Override
  public void resume() {
    scheduleFlush();
  }

  @Override
  public void close() {
    if (flushTask != null) {
      flushTask.cancel();
      flushTask = null;
    }
    if (database != null && buffer != null) {
      flushQuietly("close");
    }
    shutdownFlushExecutor();
    if (database != null) {
      database.close();
      database = null;
    }
    if (log != null) {
      log.info("Rdbms sink closed");
    }
  }

  @Override
  public void purge() {
    if (partitionId == SinkContext.PARTITION_ID_UNSET || database == null) {
      return;
    }
    awaitInFlightQuietly();
    failedBuffer = null;
    asyncFailure = null;
    buffer = new ChangeBuffer();
    // 分区级清空：仅删除本分区全部业务行与位置行，不影响其他分区，随后重建 -1 位置行
    database.removePartitionData(partitionId);
    ownPosition.set(-1L);
    ackedPosition.set(-1L);
    insertOwnPositionRow();
  }

  @Override
  public void removed() {
    if (partitionId == SinkContext.PARTITION_ID_UNSET || database == null) {
      return;
    }
    if (flushTask != null) {
      flushTask.cancel();
      flushTask = null;
    }
    awaitInFlightQuietly();
    failedBuffer = null;
    asyncFailure = null;
    buffer = new ChangeBuffer();
    // 分区移除（缩容销毁前数据已合并至存活分区）：仅删除本分区的位置行，保留历史与已迁移业务数据行
    database.removePartitionPosition(partitionId);
    ownPosition.set(-1L);
    ackedPosition.set(-1L);
  }

  /** 同步刷盘：等待在途异步批并重刷失败快照（如有），再将当前缓冲单事务批量提交。 失败时抛出——调用方若在记录处理路径上，引擎将重投递当前记录；缓冲内容未动，重试基于同一份快照。 */
  void flush() {
    awaitInFlight();
    retryFailedBufferIfAny();
    flushBuffer(buffer);
    buffer.clear();
  }

  private void swapAndFlushAsync() {
    awaitInFlight();
    retryFailedBufferIfAny();
    final long position = buffer.lastPosition();
    if (buffer.isEmpty() && position <= ownPosition.get()) {
      acknowledge(position);
      return;
    }
    final var snapshot = buffer;
    buffer = new ChangeBuffer();
    buffer.advancePosition(position);
    inFlight =
        CompletableFuture.runAsync(
            () -> {
              try {
                flushBuffer(snapshot);
              } catch (final Throwable e) {
                failedBuffer = snapshot;
                asyncFailure = e;
              }
            },
            flushExecutor);
  }

  private void retryFailedBufferIfAny() {
    final var pending = failedBuffer;
    if (pending == null) {
      return;
    }
    try {
      flushBuffer(pending);
      failedBuffer = null;
      asyncFailure = null;
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      final var cause = asyncFailure != null ? asyncFailure : e;
      throw new IllegalStateException(
          "Rdbms sink failed to retry flush at position " + pending.lastPosition(), cause);
    }
  }

  private void flushBuffer(final ChangeBuffer target) {
    final var position = target.lastPosition();
    if (target.isEmpty()) {
      // 纯跳过/无变更窗口：数据无写入，但位置行仍要与确认点保持一致
      writeOwnPositionRow(position);
      acknowledge(position);
      return;
    }
    final var sample = Timer.start();
    try (final var session = database.openSession()) {
      flusher.enqueue(session, target.view(), database.dialect());
      advanceOwnPosition(session, position);
      session.commit();
      ownPosition.accumulateAndGet(position, Math::max);
    } catch (final Exception e) {
      flushFailures.increment();
      throw new IllegalStateException("Rdbms sink failed to flush at position " + position, e);
    } finally {
      sample.stop(flushTimer);
    }
    acknowledge(position);
  }

  private void awaitInFlight() {
    final var current = inFlight;
    if (current == null) {
      return;
    }
    inFlight = null;
    try {
      current.get();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while waiting for async rdbms flush", e);
    } catch (final ExecutionException e) {
      throw new IllegalStateException("Async rdbms flush failed", e.getCause());
    }
  }

  private void awaitInFlightQuietly() {
    try {
      awaitInFlight();
    } catch (final Exception e) {
      log.warn("Pending async rdbms flush failed before cleanup", e);
    }
  }

  private void shutdownFlushExecutor() {
    if (flushExecutor == null) {
      return;
    }
    flushExecutor.shutdown();
    try {
      if (!flushExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
        flushExecutor.shutdownNow();
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      flushExecutor.shutdownNow();
    }
  }

  private void acknowledge(final long position) {
    final long previous = ackedPosition.get();
    if (position > previous && ackedPosition.compareAndSet(previous, position)) {
      controller.updatePosition(position);
    }
  }

  /**
   * 启动读取（或首启创建）本分区的位置行，仅用于 {@link #sink} 内跳过重放。位置行不回推引擎：引擎侧位置
   * 只承认框架实际投递过的确认（启动阶段框架一条未投，确认无据）；跳过窗口经空刷盘照常确认，引擎位置自然追平。
   */
  private void recoverOwnPosition() {
    final var row = findOwnPositionRow();
    if (row == null) {
      insertOwnPositionRow();
      return;
    }
    ownPosition.set(row.getExportedPosition());
    log.info(
        "Rdbms sink partition {} resumed from exported position {}",
        partitionId,
        ownPosition.get());
  }

  private SinkPositionDbModel findOwnPositionRow() {
    try (final var session = database.openSession()) {
      return SinkMappers.from(session).sinkPosition().findOne(partitionId);
    }
  }

  private void insertOwnPositionRow() {
    try (final var session = database.openSession()) {
      SinkMappers.from(session).sinkPosition().insert(positionRow(-1L));
      session.commit();
    }
  }

  /** 位置行推进，入队到调用方会话（与数据同事务提交）；位置不前进则不动。 */
  private void advanceOwnPosition(final SqlSession session, final long position) {
    if (position > ownPosition.get()) {
      SinkMappers.from(session).sinkPosition().update(positionRow(position));
    }
  }

  /** 独立会话补写位置行：空窗口推进、恢复路径逐行提交后的收尾。 */
  private void writeOwnPositionRow(final long position) {
    if (position <= ownPosition.get()) {
      return;
    }
    try (final var session = database.openSession()) {
      advanceOwnPosition(session, position);
      session.commit();
    }
    ownPosition.accumulateAndGet(position, Math::max);
  }

  private SinkPositionDbModel positionRow(final long position) {
    final var row = new SinkPositionDbModel();
    row.setPartitionId(partitionId);
    row.setSink(SINK_NAME);
    row.setExportedPosition(position);
    final var now = new Timestamp(System.currentTimeMillis());
    row.setCreatedTime(now);
    row.setUpdateTime(now);
    return row;
  }

  private void scheduleFlush() {
    if (flushTask != null) {
      flushTask.cancel();
      flushTask = null;
    }
    final Duration interval = settings.getFlushInterval();
    if (interval.isZero() || controller == null) {
      return;
    }
    flushTask = controller.scheduleTask(interval, this::onFlushTimer);
  }

  private void onFlushTimer() {
    try {
      if (settings.isAsyncFlush()) {
        if (inFlight != null && !inFlight.isDone()) {
          return;
        }
        inFlight = null;
        retryFailedBufferIfAny();
        swapAndFlushAsync();
      } else {
        flush();
      }
    } catch (final Exception e) {
      // 定时刷盘失败不打断线程：失败快照保留，下次触发或记录阈值时继续重试
      log.warn("Scheduled rdbms flush failed, will retry on next trigger", e);
    } finally {
      scheduleFlush();
    }
  }

  private void flushQuietly(final String phase) {
    try {
      flush();
    } catch (final Exception e) {
      log.warn("Failed to flush rdbms buffer during {}", phase, e);
    }
  }

  private static Map<ValueType, RecordModelHandler> defaultRoutes() {
    final Map<ValueType, RecordModelHandler> routes = new EnumMap<>(ValueType.class);
    routes.put(ValueType.PROCESS_DEFINITION, new ProcessDefinitionRecordHandler());
    routes.put(ValueType.RESOURCE_DEFINITION, new TemplateRecordHandler());
    routes.put(ValueType.PROCESS_INSTANCE, new ProcessInstanceRecordHandler());
    routes.put(ValueType.ACTIVITY, new ActivityInstanceRecordHandler());
    routes.put(ValueType.VARIABLE, new VariableRecordHandler());
    routes.put(ValueType.USER_TASK, new UserTaskRecordHandler());
    routes.put(ValueType.JOB, new JobRecordHandler());
    routes.put(ValueType.JOB_BATCH, new JobBatchRecordHandler());
    routes.put(ValueType.INCIDENT, new IncidentRecordHandler());
    routes.put(ValueType.TIMER, new TimerRecordHandler());
    routes.put(ValueType.MESSAGE_SUBSCRIPTION, new MessageSubscriptionRecordHandler());
    routes.put(ValueType.SIGNAL_SUBSCRIPTION, new SignalSubscriptionRecordHandler());
    routes.put(ValueType.CONDITIONAL_SUBSCRIPTION, new ConditionalSubscriptionRecordHandler());
    routes.put(ValueType.COMPENSATION_SUBSCRIPTION, new CompensationSubscriptionRecordHandler());
    routes.put(ValueType.DECISION_REQUIREMENTS, new DecisionRequirementDefinitionRecordHandler());
    routes.put(ValueType.DECISION_DEFINITION, new DecisionDefinitionRecordHandler());
    routes.put(ValueType.DECISION_EVALUATION, new DecisionEvaluationRecordHandler());
    routes.put(ValueType.HISTORY_CLEANUP, new HistoryCleanupRecordHandler());
    return routes;
  }
}
