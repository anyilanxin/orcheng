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
package com.anyilanxin.orcheng.store.business;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.eventlog.BatchEntryReader;
import com.anyilanxin.orcheng.eventlog.EventLog;
import com.anyilanxin.orcheng.eventlog.LoggedEntry;
import com.anyilanxin.orcheng.eventlog.RecordAvailableListener;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.RecordMetadata;
import com.anyilanxin.orcheng.protocol.business.impl.record.DefaultRecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.core.RepositoryTransaction;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.modules.key.MutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.position.MutableProcessedPositionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 日志事件重放状态机
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BusinessRepositoryProcessService extends Actor implements RecordAvailableListener {
  private static final Logger LOG = LoggerFactory.getLogger(BusinessRepositoryProcessService.class);
  private final EventLog logStream;
  private BatchEntryReader logStreamReader;
  private boolean processing = false;
  private long processPosition = -1;
  private MutableProcessedPositionRepository repositoryPosition;
  private MutableKeyGeneratorRepository repositoryKey;
  private final RecordMetadata metadata = new RecordMetadata();
  private RepositoryTransaction currentTransaction;
  private final RaftPartitionShards partitionShards;
  private final PartitionId partitionId;
  private final BusinessRepositoryAppliers applier;
  private final BusinessRepository repository;
  private final RecordValueMapper valueMapper;
  private final TransactionContext context;
  private final MeterRegistry meterRegistry;

  public BusinessRepositoryProcessService(
      final EventLog logStream,
      final BusinessRepository repository,
      final RaftPartitionShards partitionShards,
      final MeterRegistry meterRegistry) {
    this.meterRegistry = meterRegistry;
    applier = repository.getAppliers();
    valueMapper = DefaultRecordValueMapper.getInstance();
    this.logStream = logStream;
    this.repository = repository;
    context = repository.getContext();
    this.partitionShards = partitionShards;
    partitionId = partitionShards.getPartitionId();
  }

  @Override
  protected void onActorStarting() {
    logStreamReader = logStream.newBatchReader();
    initRepositoryPosition();
    logStreamReader.seekToNextBatch(processPosition);
  }

  private void initRepositoryPosition() {
    repositoryPosition = repository.processedPositionRepository();
    repositoryKey = repository.keyGeneratorRepository();
    processPosition = repositoryPosition.getLastSuccessfulProcessedRecordPosition();
  }

  @Override
  protected void onActorStarted() {
    logStream.registerRecordAvailableListener(this);
    actor.submit(this::processNextReplayEvent);
  }

  @Override
  protected void onActorClosing() {
    logStream.removeRecordAvailableListener(this);
    if (currentTransaction != null) {
      try {
        currentTransaction.rollback();
      } catch (final Exception e) {
        LOG.error(
            "Failed to rollback replay transaction while closing at position {}",
            processPosition,
            e);
      } finally {
        currentTransaction = null;
      }
    }
    if (logStreamReader != null) {
      logStreamReader.close();
      logStreamReader = null;
    }
  }

  @Override
  public void onRecordAvailable() {
    actor.submit(this::processNextReplayEvent);
  }

  void processNextReplayEvent() {
    if (processing || !logStreamReader.hasNext()) {
      return;
    }
    processing = true;
    try {
      while (logStreamReader.hasNext()) {
        final BatchEntryReader.Batch batch = logStreamReader.next();
        processReplayEvent(batch);
      }
      processing = false;
      actor.submit(this::processNextReplayEvent);
    } catch (final Exception e) {
      processing = false;
      // 停在失败批次（位置不推进）：越过它会永久丢失该批投影；后续 record-available 触发会从失败位置重试
      LOG.error("Failed to process log records; replay halted at position {}", processPosition, e);
    }
  }

  void processReplayEvent(final BatchEntryReader.Batch batch) throws Exception {
    final long[] batchLastPosition = {processPosition};
    currentTransaction = context.getCurrentTransaction();
    try {
      currentTransaction.run(
          () -> {
            while (batch.hasNext()) {
              final LoggedEntry loggedEvent = batch.next();
              metadata.reset();
              loggedEvent.readMetadata(metadata);
              final ValueType valueType = metadata.getValueType();
              final ValueLifeCycle lifeCycle = metadata.getLifeCycle();
              final RecordType recordType = metadata.getRecordType();
              final long key = loggedEvent.getKey();
              if (recordType == RecordType.EVENT) {
                final UnifiedRecordValue recordValue = valueMapper.getCacheValue(lifeCycle);
                recordValue.reset();
                loggedEvent.readValue(recordValue);
                applier.applyState(key, valueType, lifeCycle, recordValue);
              }
              batchLastPosition[0] = loggedEvent.getPosition();
              repositoryKey.setKeyIfHigher(key);
            }
            repositoryPosition.markAsProcessed(batchLastPosition[0]);
          });
      currentTransaction.commit();
      currentTransaction = null;
      processPosition = batchLastPosition[0];
    } catch (final Exception e) {
      if (currentTransaction != null) {
        try {
          currentTransaction.rollback();
        } catch (final Exception rollbackError) {
          e.addSuppressed(rollbackError);
        } finally {
          currentTransaction = null;
        }
      }
      logStreamReader.seekToNextBatch(processPosition);
      throw e;
    }
  }
}
