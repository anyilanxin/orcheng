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

import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.rocksdb.RocksdbTransactionDb;
import com.anyilanxin.orcheng.store.business.core.rocksdb.SplitPayloadWriter;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.MutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.async.AsyncRepository;
import com.anyilanxin.orcheng.store.business.modules.async.MutableAsyncRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.BatchRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.MutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.CompensationEventRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.MutableCompensationEventRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.MutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.delay.DelayRepository;
import com.anyilanxin.orcheng.store.business.modules.delay.MutableDelayRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.BpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.MutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.ByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.MutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.MutableDeploymentRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.RepositoryDeploymentRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.DmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.MutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.MutableTemplateDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.TemplateDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.DistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.DistributeSerialRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.MutableDistributeSerialRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.HistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.MutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.HistoryCleanupRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.MutableHistoryCleanupRepository;
import com.anyilanxin.orcheng.store.business.modules.incident.IncidentRepository;
import com.anyilanxin.orcheng.store.business.modules.incident.MutableIncidentRepository;
import com.anyilanxin.orcheng.store.business.modules.job.JobRepository;
import com.anyilanxin.orcheng.store.business.modules.job.MutableJobRepository;
import com.anyilanxin.orcheng.store.business.modules.key.KeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.key.MutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.message.MessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.message.MutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.position.MutableProcessedPositionRepository;
import com.anyilanxin.orcheng.store.business.modules.position.ProcessedPositionRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.MutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.secret.SecretRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.MutableSignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.SignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.sink.MutableSinkRepository;
import com.anyilanxin.orcheng.store.business.modules.sink.SinkRepository;
import com.anyilanxin.orcheng.store.business.modules.state.FrozenStateRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.MutableTimerEventRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.TimerEventRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.MutableUserTaskRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.UserTaskRepository;
import com.anyilanxin.orcheng.store.business.modules.variable.MutableVariableRepository;
import com.anyilanxin.orcheng.store.business.modules.variable.VariableRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.agrona.collections.IntHashSet;
import org.springframework.beans.factory.BeanFactory;

/**
 * RocksDB 业务面仓储实现。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
final class RocksdbBusinessRepository implements BusinessRepository {
  private final TransactionContext transaction;
  private final BusinessRepositoryAppliers appliers;
  private final DataSplitRegister splitRegister;
  private final KvStore db;
  private final ActivityInstanceRepository instanceRepository;
  private final AsyncRepository asyncRepository;
  private final BatchRepository batchRepository;
  private final DelayRepository delayRepository;
  private final SecretRepository secretRepository;
  private final BpmnResourceRepository bpmnResourceRepository;
  private final ByteArrayResourceRepository byteArrayResourceRepository;
  private final RepositoryDeploymentRepository deploymentRepository;
  private final DmnResourceRepository dmnResourceRepository;
  private final TemplateDefinitionRepository templateDefinitionRepository;
  private final DistributeParallelRepository distributeParallelRepository;
  private final DistributeSerialRepository distributeSerialRepository;
  private final SinkRepository sinkRepository;
  private final BusinessStatsRepository businessStatsRepository;
  private final HistoryCleanupRepository historyCleanupRepository;
  private final HistoryArchiveRepository historyArchiveRepository;
  private final IncidentRepository incidentRepository;
  private final JobRepository jobRepository;
  private final KeyGeneratorRepository keyGeneratorRepository;
  private final MessageEventRepository messageEventRepository;
  private final ProcessedPositionRepository processedPositionRepository;
  private final ProcessInstanceRepository processInstanceRepository;
  private final SignalEventRepository signalEventRepository;
  private final ConditionalEventRepository conditionalEventRepository;
  private final CompensationEventRepository compensationEventRepository;
  private final TimerEventRepository timerEventRepository;
  private final UserTaskRepository userTaskRepository;
  private final VariableRepository variableRepository;
  private final FrozenStateRepository frozenStateRepository;
  private final RaftPartitionShards partitionShards;

  public RocksdbBusinessRepository(
      final RaftPartitionShards partitionShards,
      final KvStore db,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry) {
    this(partitionShards, db, db.createTransactionContext(), beanFactory, meterRegistry);
  }

  public RocksdbBusinessRepository(
      final RaftPartitionShards partitionShards,
      final KvStore db,
      final TransactionContext transaction,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry) {
    this.partitionShards = partitionShards;
    this.transaction = transaction;
    this.db = db;
    splitRegister = new DataSplitRegister();
    businessStatsRepository = new BusinessStatsRepository(db, transaction, splitRegister);
    frozenStateRepository = new FrozenStateRepository(db, transaction, splitRegister);
    instanceRepository = new ActivityInstanceRepository(db, transaction, splitRegister);
    asyncRepository = new AsyncRepository(db, transaction, splitRegister);
    batchRepository = new BatchRepository(db, transaction, splitRegister);
    delayRepository = new DelayRepository(db, transaction, splitRegister);
    secretRepository = new SecretRepository(db, transaction);
    bpmnResourceRepository =
        new BpmnResourceRepository(
            db, transaction, splitRegister, beanFactory, meterRegistry, businessStatsRepository);
    byteArrayResourceRepository =
        new ByteArrayResourceRepository(db, transaction, splitRegister, businessStatsRepository);
    dmnResourceRepository =
        new DmnResourceRepository(db, transaction, splitRegister, beanFactory, meterRegistry);
    templateDefinitionRepository = new TemplateDefinitionRepository(db, transaction, splitRegister);
    deploymentRepository =
        new RepositoryDeploymentRepository(
            db,
            transaction,
            splitRegister,
            byteArrayResourceRepository,
            bpmnResourceRepository,
            dmnResourceRepository,
            templateDefinitionRepository);
    distributeParallelRepository = new DistributeParallelRepository(db, transaction, splitRegister);
    distributeSerialRepository = new DistributeSerialRepository(db, transaction, splitRegister);
    sinkRepository = new SinkRepository(db, transaction, splitRegister);
    historyCleanupRepository = new HistoryCleanupRepository(db, transaction, splitRegister);
    historyArchiveRepository =
        new HistoryArchiveRepository(db, transaction, splitRegister, businessStatsRepository);
    incidentRepository = new IncidentRepository(db, transaction, splitRegister);
    jobRepository = new JobRepository(db, transaction, splitRegister, businessStatsRepository);
    keyGeneratorRepository = new KeyGeneratorRepository(db, transaction, splitRegister);
    messageEventRepository =
        new MessageEventRepository(db, transaction, splitRegister, businessStatsRepository);
    processedPositionRepository = new ProcessedPositionRepository(db, transaction, splitRegister);
    processInstanceRepository =
        new ProcessInstanceRepository(db, transaction, splitRegister, businessStatsRepository);
    signalEventRepository =
        new SignalEventRepository(db, transaction, splitRegister, businessStatsRepository);
    conditionalEventRepository = new ConditionalEventRepository(db, transaction, splitRegister);
    compensationEventRepository = new CompensationEventRepository(db, transaction, splitRegister);
    timerEventRepository =
        new TimerEventRepository(db, transaction, splitRegister, businessStatsRepository);
    userTaskRepository =
        new UserTaskRepository(db, transaction, splitRegister, businessStatsRepository);
    variableRepository = new VariableRepository(db, transaction, splitRegister);
    appliers = new RocksdbBusinessRepositoryApplier(this);
  }

  @Override
  public void writeShardData(final int shardId, final Path snapshotDirectory) {
    try (final SplitPayloadWriter writer =
        new SplitPayloadWriter(snapshotDirectory, BusinessRepositoryColumnFamilies.KEY)) {
      for (final ShardDataSplit dataSplit : splitRegister.getDataSplits()) {
        dataSplit.splitLocalFamilyData(
            shardId,
            (key, value) -> {
              writer.write(key, value);
              return true;
            });
      }
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public void removeShardData(final int shardId) {
    final RocksdbTransactionDb rocksdbDb = (RocksdbTransactionDb) db;
    for (final ShardDataSplit dataSplit : splitRegister.getDataSplits()) {
      // 物理列族按 key 前缀路由（迁移集合含 history 根列族与 BUSINESS_SHARD_STATS，随分片自动摘除）
      dataSplit.removeLocalFamilyData(shardId, rocksdbDb::deleteRaw);
    }
  }

  @Override
  public TransactionContext getContext() {
    return transaction;
  }

  @Override
  public FrozenStateRepository frozenStateRepository() {
    return frozenStateRepository;
  }

  @Override
  public BusinessRepositoryAppliers getAppliers() {
    return appliers;
  }

  @Override
  public List<ShardDataSplit> getShardDataSplits() {
    return splitRegister.getDataSplits();
  }

  @Override
  public MutableActivityInstanceRepository instanceRepository() {
    return instanceRepository;
  }

  @Override
  public MutableAsyncRepository asyncRepository() {
    return asyncRepository;
  }

  @Override
  public MutableBatchRepository batchRepository() {
    return batchRepository;
  }

  @Override
  public MutableDelayRepository delayRepository() {
    return delayRepository;
  }

  @Override
  public SecretRepository secretRepository() {
    return secretRepository;
  }

  @Override
  public MutableBpmnResourceRepository bpmnResourceRepository() {
    return bpmnResourceRepository;
  }

  @Override
  public MutableByteArrayResourceRepository byteArrayResourceRepository() {
    return byteArrayResourceRepository;
  }

  @Override
  public MutableDeploymentRepository deploymentRepository() {
    return deploymentRepository;
  }

  @Override
  public MutableDmnResourceRepository dmnResourceRepository() {
    return dmnResourceRepository;
  }

  @Override
  public MutableTemplateDefinitionRepository templateDefinitionRepository() {
    return templateDefinitionRepository;
  }

  @Override
  public MutableDistributeParallelRepository distributeParallelRepository() {
    return distributeParallelRepository;
  }

  @Override
  public MutableDistributeSerialRepository distributeSerialRepository() {
    return distributeSerialRepository;
  }

  @Override
  public MutableSinkRepository sinkRepository() {
    return sinkRepository;
  }

  @Override
  public MutableBusinessStatsRepository businessStatsRepository() {
    return businessStatsRepository;
  }

  @Override
  public RaftPartitionShards partitionShards() {
    return partitionShards;
  }

  @Override
  public int[] partitionShardIds() {
    if (partitionShards == null) {
      throw new IllegalStateException("分区分片视图未初始化，无法汇总分片统计");
    }
    final IntHashSet all = new IntHashSet();
    final int ownShardId = partitionShards.getShardId();
    if (ownShardId > 0) {
      all.add(ownShardId);
    }
    final IntHashSet proxied = partitionShards.getProxiedShardIds();
    if (proxied != null) {
      final IntHashSet.IntIterator it = proxied.iterator();
      while (it.hasNext()) {
        final int proxiedShardId = it.nextValue();
        if (proxiedShardId > 0) {
          all.add(proxiedShardId);
        }
      }
    }
    final int[] result = new int[all.size()];
    int idx = 0;
    final IntHashSet.IntIterator it = all.iterator();
    while (it.hasNext()) {
      result[idx++] = it.nextValue();
    }
    Arrays.sort(result);
    return result;
  }

  @Override
  public MutableHistoryCleanupRepository historyCleanupRepository() {
    return historyCleanupRepository;
  }

  @Override
  public MutableHistoryArchiveRepository historyArchiveRepository() {
    return historyArchiveRepository;
  }

  @Override
  public MutableIncidentRepository incidentRepository() {
    return incidentRepository;
  }

  @Override
  public MutableJobRepository jobRepository() {
    return jobRepository;
  }

  @Override
  public MutableKeyGeneratorRepository keyGeneratorRepository() {
    return keyGeneratorRepository;
  }

  @Override
  public MutableMessageEventRepository messageEventRepository() {
    return messageEventRepository;
  }

  @Override
  public MutableProcessedPositionRepository processedPositionRepository() {
    return processedPositionRepository;
  }

  @Override
  public MutableProcessInstanceRepository processInstanceRepository() {
    return processInstanceRepository;
  }

  @Override
  public MutableSignalEventRepository signalEventRepository() {
    return signalEventRepository;
  }

  @Override
  public MutableConditionalEventRepository conditionalEventRepository() {
    return conditionalEventRepository;
  }

  @Override
  public MutableCompensationEventRepository compensationEventRepository() {
    return compensationEventRepository;
  }

  @Override
  public MutableTimerEventRepository timerEventRepository() {
    return timerEventRepository;
  }

  @Override
  public MutableUserTaskRepository userTaskRepository() {
    return userTaskRepository;
  }

  @Override
  public MutableVariableRepository variableRepository() {
    return variableRepository;
  }
}
