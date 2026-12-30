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
package com.anyilanxin.orcheng.engine.bpmn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.actor.runtime.ActorSchedulingService;
import com.anyilanxin.orcheng.actor.scheduling.PendingCommandRegistry;
import com.anyilanxin.orcheng.actor.scheduling.TimerClock;
import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiHandle;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponseWriter;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.BatchEntryReader;
import com.anyilanxin.orcheng.eventlog.EventLog;
import com.anyilanxin.orcheng.eventlog.EventLogReader;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.LogFlowControl;
import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobKindType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.structpack.buffer.BufferWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 验证 {@link EngineProcessService} 连续 {@code TIMER.TRIGGER} 组提交的正确性边界：
 *
 * <ul>
 *   <li>单 flyweight {@link EventLogReader} 语义下不发生视图覆写与漏处理；
 *   <li>紧随定时器之后的非合批命令留在游标中并在下一轮准确执行；
 *   <li>组内中段异常触发整组回滚 + seek 回起点 + 逐条安全重放，正常定时器不丢、异常定时器释放登记。
 * </ul>
 */
class EngineProcessServiceTimerGroupCommitTest {
  @TempDir Path tempDir;

  private KvStore db;
  private BusinessRepository repository;

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
    }
  }

  @Test
  void groupsConsecutiveTimersAndPreservesFollowingNonTimerCommandWithFlyweightReader()
      throws Exception {
    final List<RawEntry> entries =
        List.of(
            rawEntry(
                1,
                1001,
                TimerLifeCycle.TRIGGER,
                new TimerEventRecord().setProcessDefinitionKey("test").setDueDate(100)),
            rawEntry(
                2,
                1002,
                TimerLifeCycle.TRIGGER,
                new TimerEventRecord().setProcessDefinitionKey("test").setDueDate(101)),
            rawEntry(
                3,
                1003,
                TimerLifeCycle.TRIGGER,
                new TimerEventRecord().setProcessDefinitionKey("test").setDueDate(102)),
            rawEntry(4, 2001, JobLifeCycle.TIME_OUT, emptyJob()));
    final var reader = new FlyweightEventLogReader(entries);
    final var engine = newEngine(reader);
    engine.onActorStarting();
    final var registry = pendingRegistry(engine);
    registry.add(TimerLifeCycle.TRIGGER, 1001);
    registry.add(TimerLifeCycle.TRIGGER, 1002);
    registry.add(TimerLifeCycle.TRIGGER, 1003);
    registry.add(JobLifeCycle.TIME_OUT, 2001);

    engine.processNextEvent();

    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 1001));
    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 1002));
    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 1003));
    assertFalse(registry.contains(JobLifeCycle.TIME_OUT, 2001));
    assertEquals(4L, repository.processedPositionRepository().getLastSuccessfulProcessedRecordPosition());
  }

  @Test
  void rollsBackGroupAndReplaysSingleStepWhenMidGroupTimerFails() throws Exception {
    // 第 2 条定时器在库中存在但流程定义缺失（触发异常）；第 1/3 条不存在（合法跳过）。
    // 整组回滚并退回起点逐条重放后，3 条登记都必须正确释放且 processedPosition 推进到末尾。
    final var badTimer =
        new TimerEventRecord()
            .setTimerId(3002)
            .setDueDate(1000)
            .setProcessDefinitionKey("missing")
            .setProcessDefinitionId(999_999)
            .setTimerElementType(TimerElementType.PROCESS_START_EVENT);
    final List<RawEntry> entries =
        List.of(
            rawEntry(
                1,
                3001,
                TimerLifeCycle.TRIGGER,
                new TimerEventRecord().setProcessDefinitionKey("test").setDueDate(100)),
            rawEntry(2, 3002, TimerLifeCycle.TRIGGER, badTimer),
            rawEntry(
                3,
                3003,
                TimerLifeCycle.TRIGGER,
                new TimerEventRecord().setProcessDefinitionKey("test").setDueDate(102)));
    final var reader = new FlyweightEventLogReader(entries);
    final var engine = newEngine(reader);
    engine.onActorStarting();
    final var tx = repository.getContext().getCurrentTransaction();
    tx.run(() -> repository.timerEventRepository().save(3002, badTimer));
    tx.commit();

    final var registry = pendingRegistry(engine);
    registry.add(TimerLifeCycle.TRIGGER, 3001);
    registry.add(TimerLifeCycle.TRIGGER, 3002);
    registry.add(TimerLifeCycle.TRIGGER, 3003);

    engine.processNextEvent();

    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 3001));
    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 3002));
    assertFalse(registry.contains(TimerLifeCycle.TRIGGER, 3003));
    assertEquals(3L, repository.processedPositionRepository().getLastSuccessfulProcessedRecordPosition());
  }

  private EngineProcessService newEngine(final EventLogReader reader) {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    final var logStream = mock(EventLog.class);
    final var writer = mock(EventLogWriter.class);
    when(writer.tryAppend(any(WriteContext.class), anyList(), anyLong()))
        .thenAnswer(
            inv -> {
              final List<AppendEntry> list = inv.getArgument(1);
              return new AppendResult.Appended(100L, 100L + list.size() - 1);
            });
    when(logStream.newReader()).thenReturn(reader);
    when(logStream.newBatchReader()).thenReturn(mock(BatchEntryReader.class));
    when(logStream.newWriter()).thenReturn(writer);
    when(logStream.getFlowControl()).thenReturn(mock(LogFlowControl.class));
    final var partitionShards = mock(RaftPartitionShards.class);
    when(partitionShards.getPartitionId()).thenReturn(PartitionId.from("business-raft", 1));
    final var repositoryFactory =
        new RocksdbBusinessRepositoryFactory(
            db, partitionShards, null, new SimpleMeterRegistry());
    final var commandApiHandle = mock(CommandApiHandle.class);
    doReturn(mock(BrokerResponseWriter.class))
        .when(commandApiHandle)
        .newResponse(any(), anyLong(), anyInt());
    final var engine =
        new EngineProcessService(
            mock(JobDeliveryPort.class),
            null,
            logStream,
            repositoryFactory,
            commandApiHandle,
            partitionShards,
            mock(InterPartitionCommandSender.class),
            new SimpleMeterRegistry(),
            TimerClock.passthrough(InstantSource.system()),
            mock(ActorSchedulingService.class));
    repository = repositoryFactory.create();
    return engine;
  }

  private static PendingCommandRegistry.Stageable pendingRegistry(final EngineProcessService engine)
      throws ReflectiveOperationException {
    final var field = EngineProcessService.class.getDeclaredField("pendingCommandRegistry");
    field.setAccessible(true);
    return (PendingCommandRegistry.Stageable) field.get(engine);
  }

  private static JobRecord emptyJob() {
    return new JobRecord()
        .setJobType("test")
        .setJobKind(JobKindType.ACTIVITY)
        .setProcessDefinitionKey("test")
        .setProcessDefinitionId(1)
        .setProcessInstanceId(1)
        .setState(JobState.ACTIVE)
        .setVariables(Map.of())
        .setLocalVariables(Map.of());
  }

  private record RawEntry(long position, long key, UnsafeBuffer meta, UnsafeBuffer value) {}

  private static RawEntry rawEntry(
      final long position,
      final long key,
      final ValueLifeCycle lifeCycle,
      final UnifiedRecordValue value) {
    final var metadata = new RecordMetadata();
    metadata
        .recordType(RecordType.COMMAND)
        .valueType(lifeCycle.getValueType())
        .valueLifeCycle(lifeCycle);
    return new RawEntry(position, key, encode(metadata), encode(value));
  }

  private static UnsafeBuffer encode(final BufferWriter writer) {
    final var buf = new UnsafeBuffer(new byte[writer.getLength()]);
    writer.write(buf, 0);
    return buf;
  }

  /**
   * 精确模拟 {@code EventLogReaderImpl} 的单实例 flyweight 行为：每次 {@code hasNext()}/{@code peekNext()}
   * 都会覆写同一个 {@link LoggedEntry} 实例，专门捕捉提前调用 {@code hasNext()} 导致的视图覆写缺陷。
   */
  private static final class FlyweightEventLogReader implements EventLogReader {
    private final List<RawEntry> entries;
    private int cursor = 0;
    private boolean peeked = false;
    private long lastPosition = 0;
    private final MutableLoggedEntry flyweight = new MutableLoggedEntry();

    FlyweightEventLogReader(final List<RawEntry> entries) {
      this.entries = new ArrayList<>(entries);
    }

    @Override
    public boolean hasNext() {
      return peekNext() != null;
    }

    @Override
    public LoggedEntry next() {
      final LoggedEntry view = peekNext();
      if (view == null) {
        throw new NoSuchElementException();
      }
      lastPosition = view.getPosition();
      peeked = false;
      return view;
    }

    @Override
    public LoggedEntry peekNext() {
      if (peeked) {
        return flyweight;
      }
      if (cursor >= entries.size()) {
        return null;
      }
      flyweight.wrap(entries.get(cursor++));
      peeked = true;
      return flyweight;
    }

    @Override
    public boolean seek(final long position) {
      return seekToNextEntry(position - 1);
    }

    @Override
    public boolean seekToNextEntry(final long position) {
      peeked = false;
      if (position < 0) {
        cursor = 0;
        lastPosition = 0;
        return true;
      }
      for (int i = 0; i < entries.size(); i++) {
        if (entries.get(i).position() > position) {
          cursor = i;
          lastPosition = position;
          return true;
        }
      }
      cursor = entries.size();
      return false;
    }

    @Override
    public void seekToFirstEntry() {
      cursor = 0;
      peeked = false;
      lastPosition = 0;
    }

    @Override
    public long seekToEnd() {
      cursor = entries.size();
      peeked = false;
      lastPosition = entries.isEmpty() ? 0 : entries.get(entries.size() - 1).position();
      return lastPosition;
    }

    @Override
    public long getPosition() {
      return lastPosition;
    }

    @Override
    public void close() {}
  }

  private static final class MutableLoggedEntry implements LoggedEntry {
    private RawEntry current;

    void wrap(final RawEntry raw) {
      this.current = raw;
    }

    @Override
    public long getPosition() {
      return current.position();
    }

    @Override
    public long getSourcePosition() {
      return -1L;
    }

    @Override
    public long getKey() {
      return current.key();
    }

    @Override
    public long getTimestamp() {
      return 0L;
    }

    @Override
    public boolean isSkipProcessing() {
      return false;
    }

    @Override
    public DirectBuffer getMetadata() {
      return current.meta();
    }

    @Override
    public int getMetadataOffset() {
      return 0;
    }

    @Override
    public int getMetadataLength() {
      return current.meta().capacity();
    }

    @Override
    public DirectBuffer getValue() {
      return current.value();
    }

    @Override
    public int getValueOffset() {
      return 0;
    }

    @Override
    public int getValueLength() {
      return current.value().capacity();
    }
  }
}
