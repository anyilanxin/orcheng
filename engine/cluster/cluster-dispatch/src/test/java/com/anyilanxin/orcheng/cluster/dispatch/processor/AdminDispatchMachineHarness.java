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
package com.anyilanxin.orcheng.cluster.dispatch.processor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.cluster.cluster.ClusterMembershipService;
import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventProcessorSingleState;
import com.anyilanxin.orcheng.cluster.dispatch.LogEventWriter;
import com.anyilanxin.orcheng.cluster.dispatch.SideEffectProducer;
import com.anyilanxin.orcheng.cluster.dispatch.api.ClusterDispatchClient;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.clustermeta.processor.AdminClusterMetaUpdateProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.processor.AdminDispatchChangeReplicationProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.processor.AdminDispatchClusterCreatingProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.processor.AdminDispatchClusterExecutingProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.dispatch.processor.AdminDispatchCompleteProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.execution.processor.AdminDispatchExecutionAcknowledgeProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.admin.execution.processor.AdminDispatchExecutionExecutingProcessor;
import com.anyilanxin.orcheng.cluster.dispatch.command.delayed.DelayedDelayChecker;
import com.anyilanxin.orcheng.cluster.dispatch.command.delayed.processor.DelayedTriggerProcessor;
import com.anyilanxin.orcheng.configuration.broker.ManageRaftCfg;
import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminDispatchPlanExecutionRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.delayed.DelayedRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionRecordValue;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.record.command.delayed.DelayedType;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.protocol.admin.impl.eventlog.AdminLogRecord;
import com.anyilanxin.orcheng.store.admin.AdminStoreAppliers;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 管理面调度状态机确定性测试台：真实 SQLite 存储 + 真实 applier + 录制式 {@link LogEventWriter}——addEvent
 * 即写日志并物化（对齐引擎 addEvent=addLog+addState 语义），addCommand 入待处理队列由 {@link #drain()} 模拟提交后逐命令处理
 * （一命令一处理轮=一批次，同轮条目断言批原子性）。
 *
 * <p>leader 转移模拟 = {@link #recovered}：新 harness 只重放日志 EVENT 条目（对齐 DispatchProcessService.recover 只回放
 * EVENT 走 applier），命令不重放（已被处理、其事件已在日志）。
 *
 * @author zxuanhong
 * @since 2026.12
 */
@SuppressWarnings({"unchecked", "rawtypes"})
final class AdminDispatchMachineHarness implements AutoCloseable {
  /** 日志条目：event 区分事件/命令，batch 为处理轮次编号（同轮=同批提交） */
  record Entry(int batch, boolean event, long key, AdminValueLifeCycle lifeCycle, long requestId,
      UnifiedRecordValue value) {}

  /** 外部环境：成员池与分区 leader（转移前后共享同一 mock，测试中途可重置返回值） */
  record Env(ClusterMembershipService membership, ClusterTopologyService topology) {}

  final SqliteAdminStore store;
  final AdminDomainStore admin;
  final List<AdminDispatchPlanExecutionRecord> sends = new ArrayList<>();
  final List<Long> scheduledDueDates = new ArrayList<>();
  final List<String> errorResponses = new ArrayList<>();

  private final AdminStoreAppliers appliers;
  private final LogEventWriter writer;
  private final Env env;
  private final ClusterDispatchClient dispatchClient;
  private final DelayedDelayChecker delayChecker;
  private final List<LogEventProcessorSingleState> processors = new ArrayList<>();
  private final List<AdminValueLifeCycle> processorLifeCycles = new ArrayList<>();

  private long clock = 1_000L;
  private long keySeq = 1_000L;
  private int batchSeq = 0;
  private int currentBatch = 0;
  private final List<Entry> log = new ArrayList<>();
  private final ArrayDeque<Entry> pending = new ArrayDeque<>();
  private final List<SideEffectProducer> pendingSideEffects = new ArrayList<>();

  AdminDispatchMachineHarness(final Path directory, final Env env) throws IOException {
    this.env = env;
    store = SqliteAdminStore.open(directory);
    admin = store.adminRepository();
    appliers = store.getAppliers();
    dispatchClient = mock(ClusterDispatchClient.class);
    delayChecker = mock(DelayedDelayChecker.class);
    writer = mock(LogEventWriter.class);
    stubWriter();
    registerProcessors();
  }

  private void stubWriter() {
    when(writer.getRepository()).thenReturn(store);
    when(writer.getMembershipService()).thenReturn(env.membership());
    when(writer.getClusterTopologyService()).thenReturn(env.topology());
    when(writer.getDispatchClient()).thenReturn(dispatchClient);
    when(writer.getAdminRaft()).thenReturn(mock(ManageRaftCfg.class));
    when(writer.getDelayChecker()).thenReturn(delayChecker);
    when(writer.nextKey()).thenAnswer(inv -> ++keySeq);
    when(writer.millis()).thenAnswer(inv -> clock);
    doAnswer(inv -> {
      final var lifeCycle = (AdminValueLifeCycle) inv.getArgument(1);
      applyEvent(inv.getArgument(0), lifeCycle, inv.getArgument(2), inv.getArgument(3));
      return null;
    }).when(writer).addEvent(anyLong(), any(AdminValueLifeCycle.class), anyLong(),
        any(UnifiedRecordValue.class));
    doAnswer(inv -> {
      final var lifeCycle = (AdminValueLifeCycle) inv.getArgument(0);
      applyEvent(-1L, lifeCycle, inv.getArgument(1), inv.getArgument(2));
      return null;
    }).when(writer).addEvent(any(AdminValueLifeCycle.class), anyLong(),
        any(UnifiedRecordValue.class));
    doAnswer(inv -> {
      queue(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3));
      return null;
    }).when(writer).addCommand(anyLong(), any(AdminValueLifeCycle.class), anyLong(),
        any(UnifiedRecordValue.class));
    doAnswer(inv -> {
      queue(-1L, inv.getArgument(0), inv.getArgument(1), inv.getArgument(2));
      return null;
    }).when(writer).addCommand(any(AdminValueLifeCycle.class), anyLong(),
        any(UnifiedRecordValue.class));
    doAnswer(inv -> {
      errorResponses.add((String) inv.getArgument(2));
      return null;
    }).when(writer).adErrorResponse(anyLong(), anyInt(), any(String.class));
    doAnswer(inv -> {
      sends.add((AdminDispatchPlanExecutionRecord) inv.getArgument(0));
      return null;
    }).when(dispatchClient).send(any(PartitionExecutionRecordValue.class), any(byte[].class));
    doAnswer(inv -> {
      scheduledDueDates.add((Long) inv.getArgument(0));
      return null;
    }).when(delayChecker).schedule(anyLong());
    doAnswer(inv -> {
      pendingSideEffects.add(inv.getArgument(0));
      return null;
    }).when(writer).addSideEffect(any(SideEffectProducer.class));
  }

  private void applyEvent(final Object key, final AdminValueLifeCycle lifeCycle,
      final Object requestId, final Object value) {
    final var copy = copy(value, lifeCycle);
    appliers.applyState((Long) key, lifeCycle.getValueType(), lifeCycle, copy);
    log.add(new Entry(currentBatch, true, (Long) key, lifeCycle, (Long) requestId, copy));
  }

  private void queue(final Object key, final Object lifeCycle, final Object requestId,
      final Object value) {
    final var lc = (AdminValueLifeCycle) lifeCycle;
    pending.add(
        new Entry(currentBatch, false, (Long) key, lc, (Long) requestId, copy(value, lc)));
  }

  private UnifiedRecordValue copy(final Object value, final AdminValueLifeCycle lifeCycle) {
    return DefaultRecordValueMapper.getInstance().copyValue(lifeCycle, (UnifiedRecordValue) value);
  }

  private void registerProcessors() {
    register(new AdminDispatchChangeReplicationProcessor(writer));
    register(new AdminDispatchClusterCreatingProcessor(writer));
    register(new AdminDispatchClusterExecutingProcessor(writer));
    register(new AdminDispatchCompleteProcessor(writer));
    register(new AdminClusterMetaUpdateProcessor(writer));
    register(new AdminDispatchExecutionExecutingProcessor(writer));
    register(new AdminDispatchExecutionAcknowledgeProcessor(writer));
    register(new DelayedTriggerProcessor(writer));
  }

  private void register(final LogEventProcessorSingleState processor) {
    processors.add(processor);
    processorLifeCycles.add(processor.valueLifeCycle());
  }

  /** 模拟日志提交后的命令处理：逐命令处理一轮，处理期间新排队命令在后续轮次消化（对齐 processNextEvent 循环） */
  void drain() {
    while (!pending.isEmpty()) {
      final Entry entry = pending.poll();
      // 命令条目保留入队批次号（与同轮创建的事件同批=同次 append）；处理轮次号只用于本轮新建条目
      log.add(entry);
      invoke(entry.lifeCycle(), entry.key(), entry.requestId(),
          copy(entry.value(), entry.lifeCycle()));
    }
  }

  /** 直接以指定生命周期驱动处理器（构造外部输入与竞态重放；命令走此入口后需手动 drain） */
  void invoke(final AdminValueLifeCycle lifeCycle, final long key, final long requestId,
      final UnifiedRecordValue value) {
    final int index = processorLifeCycles.indexOf(lifeCycle);
    if (index < 0) {
      throw new IllegalStateException("测试台未注册处理器: " + lifeCycle);
    }
    currentBatch = ++batchSeq;
    pendingSideEffects.clear();
    final AdminLogRecord record = mock(AdminLogRecord.class);
    when(record.getRequestId()).thenReturn(requestId);
    when(record.getValue()).thenReturn(value);
    processors.get(index).processRecord(record);
    // 模拟单批提交完成后的 Post-Commit 副作用刷出
    final List<SideEffectProducer> toFlush = new ArrayList<>(pendingSideEffects);
    pendingSideEffects.clear();
    toFlush.forEach(SideEffectProducer::flush);
  }

  /** leader 转移：新 store 重放日志全部 EVENT 条目（对齐 recover 只回放 EVENT），命令不重放；日志条目全量携带 */
  AdminDispatchMachineHarness recovered(final Path directory) throws IOException {
    final var next = new AdminDispatchMachineHarness(directory, env);
    for (final Entry entry : log) {
      if (entry.event()) {
        next.appliers.applyState(entry.key(), entry.lifeCycle().getValueType(),
            entry.lifeCycle(), copy(entry.value(), entry.lifeCycle()));
      }
    }
    next.log.addAll(log);
    return next;
  }

  /** 未触发的指定类型延迟任务 id（已创建且未 TRIGGERED） */
  List<Long> pendingDelayedIds(final DelayedType type) {
    final Set<Long> triggered = new HashSet<>();
    final List<Long> created = new ArrayList<>();
    for (final Entry entry : log) {
      if (!entry.event() || !(entry.value() instanceof final DelayedRecord delayed)) {
        continue;
      }
      if (entry.lifeCycle() == DelayedLifeCycle.CREATED && delayed.getDelayedType() == type) {
        created.add(delayed.getDelayedId());
      } else if (entry.lifeCycle() == DelayedLifeCycle.TRIGGERED) {
        triggered.add(delayed.getDelayedId());
      }
    }
    created.removeAll(triggered);
    return created;
  }

  /** 触发延迟任务（对齐调度器到期投递 TRIGGER 命令） */
  void fireDelayed(final long delayedId) {
    final var delayed = store.delayedRepository().getDispatchDelayed(delayedId);
    invoke(DelayedLifeCycle.TRIGGER, delayedId, -1L, delayed);
    drain();
  }

  List<Entry> log() {
    return log;
  }

  @Override
  public void close() throws IOException {
    store.close();
  }
}
