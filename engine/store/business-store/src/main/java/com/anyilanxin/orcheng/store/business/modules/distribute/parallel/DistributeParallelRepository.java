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
package com.anyilanxin.orcheng.store.business.modules.distribute.parallel;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.distribute.parallel.DistributeParallelRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel.DistributeParallelLifeCycle;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.RockShardDataSplit;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.IntType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.record.DistributeParallelIndexRecordEntity;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.record.DistributeParallelRecordEntity;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.record.ManagedPartitionDistEntity;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.record.PartitionDistQueueEntity;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 并行分发域仓储实现（含全局有序分发序号、流水、受管分区、目标队列与全球水印）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DistributeParallelRepository
    implements MutableDistributeParallelRepository, RockShardDataSplit {
  private static final Logger LOG = LoggerFactory.getLogger(DistributeParallelRepository.class);
  private static final long SINGLETON_KEY = 0L;

  private final LongType distributeIdDbKey;
  private final DistributeParallelRecordEntity distributeRecordEntityDbValue;
  private final ColumnFamily<LongType, DistributeParallelRecordEntity> distributeColumnFamily;
  private final DistributeParallelRecord recordBuffer;
  private final DistributeParallelIndexRecordEntity distributeIndexRecordEntityDbValue;
  private final ColumnFamily<LongType, DistributeParallelIndexRecordEntity>
      distributeIndexColumnFamily;

  // 有序分发新列族
  private final LongType singletonDbKey;
  private final LongType seqDbValue;
  private final ColumnFamily<LongType, LongType> distributeSequenceColumnFamily;
  private final ColumnFamily<LongType, LongType> globalDistWatermarkColumnFamily;

  private final LongType distSeqDbKey;
  private final DistributeParallelRecordEntity logEntityDbValue;
  private final ColumnFamily<LongType, DistributeParallelRecordEntity> distributeLogColumnFamily;

  private final IntType partitionIdDbKey;
  private final ManagedPartitionDistEntity managedPartitionDbValue;
  private final ColumnFamily<IntType, ManagedPartitionDistEntity> managedPartitionColumnFamily;

  private final CompositeKeyType<IntType, LongType> queueCompositeDbKey;
  private final PartitionDistQueueEntity queueEntityDbValue;
  private final ColumnFamily<CompositeKeyType<IntType, LongType>, PartitionDistQueueEntity>
      partitionQueueColumnFamily;

  public DistributeParallelRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    splitRegister.register(this);
    distributeIdDbKey = new LongType();
    recordBuffer = new DistributeParallelRecord();
    distributeRecordEntityDbValue = new DistributeParallelRecordEntity();
    distributeColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_PARALLEL,
            transaction,
            distributeIdDbKey,
            distributeRecordEntityDbValue);

    distributeIndexRecordEntityDbValue = new DistributeParallelIndexRecordEntity();
    distributeIndexColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_PARALLEL_INDEX,
            transaction,
            distributeIdDbKey,
            distributeIndexRecordEntityDbValue);

    singletonDbKey = new LongType();
    singletonDbKey.wrapLong(SINGLETON_KEY);
    seqDbValue = new LongType();
    distributeSequenceColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_SEQUENCE,
            transaction,
            singletonDbKey,
            seqDbValue);
    globalDistWatermarkColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.GLOBAL_DIST_WATERMARK,
            transaction,
            singletonDbKey,
            seqDbValue);

    distSeqDbKey = new LongType();
    logEntityDbValue = new DistributeParallelRecordEntity();
    distributeLogColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_LOG,
            transaction,
            distSeqDbKey,
            logEntityDbValue);

    partitionIdDbKey = new IntType();
    managedPartitionDbValue = new ManagedPartitionDistEntity();
    managedPartitionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_MANAGED_PARTITION,
            transaction,
            partitionIdDbKey,
            managedPartitionDbValue);

    queueCompositeDbKey = new CompositeKeyType<>(partitionIdDbKey, distSeqDbKey);
    queueEntityDbValue = new PartitionDistQueueEntity();
    partitionQueueColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DISTRIBUTE_PARTITION_QUEUE,
            transaction,
            queueCompositeDbKey,
            queueEntityDbValue);
  }

  @Override
  public void save(final long key, final DistributeParallelRecord record) {
    distributeIdDbKey.wrapLong(key);
    distributeRecordEntityDbValue.reset();
    distributeRecordEntityDbValue.wrap(record);
    distributeColumnFamily.put(distributeIdDbKey, distributeRecordEntityDbValue);
    distributeIndexRecordEntityDbValue.setDistributeIndex(record.getDistributeIndex());
    distributeIndexRecordEntityDbValue.setDistributeId(key);
    distributeIndexColumnFamily.put(distributeIdDbKey, distributeIndexRecordEntityDbValue);
  }

  @Override
  public void saveWithSequence(final long key, final DistributeParallelRecord record) {
    save(key, record);
    final long distSeq = record.getDistSeq();
    if (distSeq <= 0L) {
      return;
    }
    // 1. 推进 1 分区序列号与自身全球水位
    final long latest = getLatestDistSeq();
    if (distSeq > latest) {
      singletonDbKey.wrapLong(SINGLETON_KEY);
      seqDbValue.wrapLong(distSeq);
      distributeSequenceColumnFamily.put(singletonDbKey, seqDbValue);
    }
    advanceWatermark(distSeq);

    // 2. 写入完整分发流水
    distSeqDbKey.wrapLong(distSeq);
    logEntityDbValue.reset();
    logEntityDbValue.wrap(record);
    distributeLogColumnFamily.put(distSeqDbKey, logEntityDbValue);

    // 3. 严格校验受管台账并逐分区入队（只要登记存在即记账，含 awaitingScaleUp=true；禁止懒登记，未知目标必须显式报错）
    for (final Integer targetPartitionId : record.getDistributeIndex()) {
      partitionIdDbKey.wrapInt(targetPartitionId);
      if (managedPartitionColumnFamily.get(partitionIdDbKey) == null) {
        throw new IllegalStateException(
            "Target partition "
                + targetPartitionId
                + " is not registered in DISTRIBUTE_MANAGED_PARTITION for distSeq="
                + distSeq
                + " (distributeId="
                + key
                + ")");
      }
      distSeqDbKey.wrapLong(distSeq);
      queueEntityDbValue.reset();
      queueEntityDbValue.setDistributeId(key).setCatchUpOnly(false);
      partitionQueueColumnFamily.put(queueCompositeDbKey, queueEntityDbValue);
    }
  }

  @Override
  public void update(final long key, final DistributeParallelRecord record) {
    distributeIdDbKey.wrapLong(key);
    distributeRecordEntityDbValue.reset();
    distributeRecordEntityDbValue.wrap(record);
    distributeColumnFamily.put(distributeIdDbKey, distributeRecordEntityDbValue);
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {
    // DISTRIBUTE_PARALLEL* 均声明为 DEFAULT_COLUMN_FAMILY(本地数据, 集群变更不迁移);
    // GLOBAL_DIST_WATERMARK 声明为 GLOBAL_COLUMN_FAMILY(随引导快照整列族拷贝), 无可拆分行
  }

  @Override
  public void removeDistribute(final long key) {
    distributeIdDbKey.wrapLong(key);
    distributeColumnFamily.delete(distributeIdDbKey);
    distributeIndexColumnFamily.delete(distributeIdDbKey);
  }

  @Override
  public void ackDistribute(final long key, final int currentDistributeIndex) {
    distributeIdDbKey.wrapLong(key);
    distributeIndexRecordEntityDbValue.reset();
    if (distributeIndexColumnFamily.get(distributeIdDbKey) != null) {
      distributeIndexRecordEntityDbValue.removeDistributeIndex(currentDistributeIndex);
      if (distributeIndexRecordEntityDbValue.getDistributeIndex().isEmpty()) {
        distributeIndexColumnFamily.delete(distributeIdDbKey);
      } else {
        distributeIndexColumnFamily.put(distributeIdDbKey, distributeIndexRecordEntityDbValue);
      }
    }
  }

  @Override
  public void ackDistributeWithQueue(
      final long key, final int partitionId, final long distSeq, final boolean catchUpOnly) {
    if (distSeq > 0L) {
      partitionIdDbKey.wrapInt(partitionId);
      distSeqDbKey.wrapLong(distSeq);
      partitionQueueColumnFamily.delete(queueCompositeDbKey);

      final long latest = getLatestDistSeq();
      final boolean queueEmpty = getPartitionQueueHead(partitionId) == null;
      partitionIdDbKey.wrapInt(partitionId);
      managedPartitionDbValue.reset();
      if (managedPartitionColumnFamily.get(partitionIdDbKey) != null) {
        final long newAcked = Math.max(managedPartitionDbValue.getAckedDistSeq(), distSeq);
        final boolean stillSyncing =
            managedPartitionDbValue.isSyncing() && !(queueEmpty && newAcked >= latest);
        // 保留 awaitingScaleUp 不变：仅 scaleUpPartition 可清除 awaitingScaleUp，防止提前开闸
        final boolean awaitingScaleUp = managedPartitionDbValue.isAwaitingScaleUp();
        managedPartitionDbValue
            .setPartitionId(partitionId)
            .setAckedDistSeq(newAcked)
            .setSyncing(stillSyncing)
            .setAwaitingScaleUp(awaitingScaleUp);
        managedPartitionColumnFamily.put(partitionIdDbKey, managedPartitionDbValue);
      } else {
        // 防僵尸复活：已被缩容删除或从未登记的分区严禁通过迟到 ACK 重新写回受管台账
        LOG.warn(
            "Ignoring late ACK from unmanaged/removed partition={} (distSeq={}, distributeId={})",
            partitionId,
            distSeq,
            key);
      }
    }
    if (!catchUpOnly) {
      ackDistribute(key, partitionId);
    }
  }

  @Override
  public void advanceWatermark(final long distSeq) {
    if (distSeq <= 0L) {
      return;
    }
    final long current = getLastAppliedDistSeq();
    if (distSeq > current) {
      singletonDbKey.wrapLong(SINGLETON_KEY);
      seqDbValue.wrapLong(distSeq);
      globalDistWatermarkColumnFamily.put(singletonDbKey, seqDbValue);
    }
  }

  @Override
  public void scaleUpPartition(final int partitionId, final long snapDistSeq) {
    final long latest = getLatestDistSeq();
    final long normalizedSnap = Math.max(0L, snapDistSeq);

    partitionIdDbKey.wrapInt(partitionId);
    managedPartitionDbValue.reset();
    final boolean exists = managedPartitionColumnFamily.get(partitionIdDbKey) != null;
    // 一律单调取较大值：JOIN 期间若已有提前到达的 DISTRIBUTE_ACK 推进水位，绝不被旧快照水位回滚
    final long effectiveAcked =
        exists
            ? Math.max(managedPartitionDbValue.getAckedDistSeq(), normalizedSnap)
            : normalizedSnap;

    // ① 裁低：收集并删除 QUEUE[partitionId] 中所有 distSeq <= effectiveAcked，对 !catchUpOnly 同步解除阶段一屏障
    record PrunedEntry(long distSeq, long distributeId, boolean catchUpOnly) {}
    final List<PrunedEntry> prunedEntries = new ArrayList<>();
    partitionIdDbKey.wrapInt(partitionId);
    partitionQueueColumnFamily.whileEqualPrefix(
        partitionIdDbKey,
        (key, value) -> {
          final long seq = key.getSecond().getValue();
          if (seq > effectiveAcked) {
            return false;
          }
          prunedEntries.add(new PrunedEntry(seq, value.getDistributeId(), value.isCatchUpOnly()));
          return true;
        });
    for (final PrunedEntry entry : prunedEntries) {
      partitionIdDbKey.wrapInt(partitionId);
      distSeqDbKey.wrapLong(entry.distSeq());
      partitionQueueColumnFamily.delete(queueCompositeDbKey);
      if (!entry.catchUpOnly()) {
        ackDistribute(entry.distributeId(), partitionId);
      }
    }

    // ② 补洞兜底（老快照边界）：(effectiveAcked, latest] 若已入队则保留原 catchUpOnly；缺失则查流水补插 catchUpOnly=true
    for (long seq = effectiveAcked + 1L; seq <= latest; seq++) {
      partitionIdDbKey.wrapInt(partitionId);
      distSeqDbKey.wrapLong(seq);
      if (partitionQueueColumnFamily.exists(queueCompositeDbKey)) {
        continue;
      }
      logEntityDbValue.reset();
      if (distributeLogColumnFamily.get(distSeqDbKey) == null) {
        throw new IllegalStateException(
            "DISTRIBUTE_LOG missing required distSeq="
                + seq
                + " while syncing partition="
                + partitionId
                + " from effectiveAcked="
                + effectiveAcked
                + " to latestDistSeq="
                + latest);
      }
      final long distributeId = logEntityDbValue.getDistributeId();
      partitionIdDbKey.wrapInt(partitionId);
      distSeqDbKey.wrapLong(seq);
      queueEntityDbValue.reset();
      queueEntityDbValue.setDistributeId(distributeId).setCatchUpOnly(true);
      partitionQueueColumnFamily.put(queueCompositeDbKey, queueEntityDbValue);
    }

    // ③ 落台账：推进 ackedDistSeq=effectiveAcked 并清除 awaitingScaleUp=false
    final boolean queueNonEmpty = getPartitionQueueHead(partitionId) != null;
    final boolean stillSyncing = queueNonEmpty || effectiveAcked < latest;
    partitionIdDbKey.wrapInt(partitionId);
    managedPartitionDbValue.reset();
    managedPartitionDbValue
        .setPartitionId(partitionId)
        .setAckedDistSeq(effectiveAcked)
        .setSyncing(stillSyncing)
        .setAwaitingScaleUp(false);
    managedPartitionColumnFamily.put(partitionIdDbKey, managedPartitionDbValue);
  }

  @Override
  public void removeManagedPartition(final int partitionId) {
    partitionIdDbKey.wrapInt(partitionId);
    managedPartitionColumnFamily.delete(partitionIdDbKey);

    // 收集后删除，避免边迭代边修改同一列族
    final List<Long> seqsToDelete = new ArrayList<>();
    partitionQueueColumnFamily.whileEqualPrefix(
        partitionIdDbKey,
        (key, _) -> {
          seqsToDelete.add(key.getSecond().getValue());
          return true;
        });
    for (final Long seq : seqsToDelete) {
      partitionIdDbKey.wrapInt(partitionId);
      distSeqDbKey.wrapLong(seq);
      partitionQueueColumnFamily.delete(queueCompositeDbKey);
    }

    // 从全部在途 DISTRIBUTE_PARALLEL_INDEX 摘除已删除分区
    final List<Long> affectedDistributeIds = new ArrayList<>();
    distributeIndexColumnFamily.forEach(
        entity -> {
          if (entity.getDistributeIndex().contains(partitionId)) {
            affectedDistributeIds.add(entity.getDistributeId());
          }
        });
    for (final Long distId : affectedDistributeIds) {
      ackDistribute(distId, partitionId);
    }
  }

  @Override
  public void registerManagedPartitions(
      final List<Integer> partitionIds, final boolean scaleUpPreRegister) {
    if (partitionIds == null || partitionIds.isEmpty()) {
      return;
    }
    if (scaleUpPreRegister) {
      // 扩容引导前预登记（「存在即记账」）：对未知分区写 acked=0, syncing=true, awaitingScaleUp=true，
      // 不补插旧 1..latest，但立即纳入后续新部署记账与 GC 下界，待 scaleUpPartition 携真实快照水位裁低推高并转正
      for (final Integer rawId : partitionIds) {
        if (rawId == null || rawId <= 0 || rawId == Protocol.DEPLOYMENT_PARTITION) {
          continue;
        }
        final int partitionId = rawId;
        partitionIdDbKey.wrapInt(partitionId);
        if (managedPartitionColumnFamily.exists(partitionIdDbKey)) {
          continue;
        }
        managedPartitionDbValue.reset();
        managedPartitionDbValue
            .setPartitionId(partitionId)
            .setAckedDistSeq(0L)
            .setSyncing(true)
            .setAwaitingScaleUp(true);
        managedPartitionColumnFamily.put(partitionIdDbKey, managedPartitionDbValue);
      }
      return;
    }

    final long latest = getLatestDistSeq();
    boolean logComplete = true;
    if (latest > 0L) {
      for (long seq = 1L; seq <= latest; seq++) {
        distSeqDbKey.wrapLong(seq);
        if (!distributeLogColumnFamily.exists(distSeqDbKey)) {
          logComplete = false;
          break;
        }
      }
    }
    for (final Integer rawId : partitionIds) {
      if (rawId == null || rawId <= 0 || rawId == Protocol.DEPLOYMENT_PARTITION) {
        continue;
      }
      final int partitionId = rawId;
      partitionIdDbKey.wrapInt(partitionId);
      managedPartitionDbValue.reset();
      if (managedPartitionColumnFamily.get(partitionIdDbKey) != null
          && !managedPartitionDbValue.isAwaitingScaleUp()) {
        // 幂等跳过：绝不覆盖或回退已有已转正受管分区的水位与同步状态
        continue;
      }
      managedPartitionDbValue.reset();
      managedPartitionDbValue
          .setPartitionId(partitionId)
          .setAckedDistSeq(0L)
          .setSyncing(latest > 0L)
          .setAwaitingScaleUp(false);
      managedPartitionColumnFamily.put(partitionIdDbKey, managedPartitionDbValue);

      if (latest > 0L) {
        if (!logComplete) {
          // 仅旧集群升级极端场景可能出现：严禁伪造 acked=latest，显式保留 acked=0/syncing=true 并告警
          LOG.error(
              "DISTRIBUTE_LOG missing early history while registering partition={} (latest={});"
                  + " keeping ackedDistSeq=0, syncing=true pending sync check or operator action",
              partitionId,
              latest);
          continue;
        }
        for (long seq = 1L; seq <= latest; seq++) {
          distSeqDbKey.wrapLong(seq);
          logEntityDbValue.reset();
          if (distributeLogColumnFamily.get(distSeqDbKey) == null) {
            throw new IllegalStateException(
                "DISTRIBUTE_LOG missing required distSeq="
                    + seq
                    + " while registering partition="
                    + partitionId
                    + " (latest="
                    + latest
                    + ")");
          }
          final long distributeId = logEntityDbValue.getDistributeId();
          partitionIdDbKey.wrapInt(partitionId);
          distSeqDbKey.wrapLong(seq);
          if (!partitionQueueColumnFamily.exists(queueCompositeDbKey)) {
            queueEntityDbValue.reset();
            queueEntityDbValue.setDistributeId(distributeId).setCatchUpOnly(true);
            partitionQueueColumnFamily.put(queueCompositeDbKey, queueEntityDbValue);
          }
        }
      }
    }
  }

  @Override
  public int gcDistributeLog(final long gcWatermark) {
    if (gcWatermark <= 0L) {
      return 0;
    }
    final List<Long> toDelete = new ArrayList<>();
    distributeLogColumnFamily.whileTrue(
        (key, _) -> {
          final long seq = key.getValue();
          if (seq > gcWatermark) {
            return false;
          }
          toDelete.add(seq);
          return true;
        });
    for (final Long seq : toDelete) {
      distSeqDbKey.wrapLong(seq);
      distributeLogColumnFamily.delete(distSeqDbKey);
    }
    return toDelete.size();
  }

  @Override
  public DistributeParallelRecord getDistribute(final long key) {
    distributeIdDbKey.wrapLong(key);
    return Optional.ofNullable(distributeColumnFamily.get(distributeIdDbKey))
        .map(v -> v.unwrap(recordBuffer))
        .orElse(null);
  }

  @Override
  public boolean haveDistributeAck(final long key) {
    distributeIdDbKey.wrapLong(key);
    return Optional.ofNullable(distributeIndexColumnFamily.get(distributeIdDbKey)).isPresent();
  }

  @Override
  public List<Integer> getDistributeRemainIndex(final long key) {
    distributeIdDbKey.wrapLong(key);
    // 实体复用安全：拷贝出列表，调用方持有期间不受后续实体复位影响
    return Optional.ofNullable(distributeIndexColumnFamily.get(distributeIdDbKey))
        .map(entity -> List.copyOf(entity.getDistributeIndex()))
        .orElseGet(List::of);
  }

  @Override
  public void foreachRetriableDistribution(final WaitDistributionVisitor visitor) {
    distributeIndexColumnFamily.forEach(
        distributeIndexRecordEntity -> {
          final List<Integer> distributeIndex = distributeIndexRecordEntity.getDistributeIndex();
          if (distributeIndex.isEmpty()) {
            return;
          }
          final Integer first = distributeIndex.getFirst();
          distributeIdDbKey.wrapLong(distributeIndexRecordEntity.getDistributeId());
          distributeRecordEntityDbValue.reset();
          distributeColumnFamily.get(distributeIdDbKey);
          distributeRecordEntityDbValue.setCurrentDistributeIndex(first);
          visitor.visit(
              distributeIndexRecordEntity.getDistributeId(),
              distributeRecordEntityDbValue.unwrap(recordBuffer));
        });
  }

  @Override
  public void foreachRetriableDistributionAfter(final WaitDistributionVisitor visitor) {
    distributeColumnFamily.forEach(
        distributeRecord -> {
          if (distributeRecord.getLifeCycle()
              == DistributeParallelLifeCycle.DISTRIBUTE_AFTER_STARTED) {
            visitor.visit(
                distributeRecord.getDistributeId(), distributeRecord.unwrap(recordBuffer));
          }
        });
  }

  @Override
  public long getLatestDistSeq() {
    singletonDbKey.wrapLong(SINGLETON_KEY);
    final LongType val = distributeSequenceColumnFamily.get(singletonDbKey);
    return val == null ? 0L : val.getValue();
  }

  @Override
  public long getLastAppliedDistSeq() {
    singletonDbKey.wrapLong(SINGLETON_KEY);
    final LongType val = globalDistWatermarkColumnFamily.get(singletonDbKey);
    return val == null ? 0L : val.getValue();
  }

  @Override
  public DistributeParallelRecord getLogEntry(final long distSeq) {
    distSeqDbKey.wrapLong(distSeq);
    logEntityDbValue.reset();
    if (distributeLogColumnFamily.get(distSeqDbKey) == null) {
      return null;
    }
    return logEntityDbValue.unwrap(recordBuffer);
  }

  @Override
  public List<Integer> getManagedPartitionIds() {
    // 只要登记存在即记账（包含 awaitingScaleUp=true 的扩容新分区）
    final List<Integer> ids = new ArrayList<>();
    managedPartitionColumnFamily.forEach((key, _) -> ids.add(key.getValue()));
    ids.sort(Integer::compareTo);
    return ids;
  }

  @Override
  public List<Integer> getReadyManagedPartitionIds() {
    final List<Integer> ids = new ArrayList<>();
    managedPartitionColumnFamily.forEach(
        (key, entity) -> {
          if (!entity.isAwaitingScaleUp()) {
            ids.add(key.getValue());
          }
        });
    ids.sort(Integer::compareTo);
    return ids;
  }

  @Override
  public List<Integer> getAllRecordedPartitionIds() {
    return getManagedPartitionIds();
  }

  @Override
  public ManagedPartitionState getManagedPartition(final int partitionId) {
    partitionIdDbKey.wrapInt(partitionId);
    managedPartitionDbValue.reset();
    if (managedPartitionColumnFamily.get(partitionIdDbKey) == null) {
      return null;
    }
    return new ManagedPartitionState(
        managedPartitionDbValue.getPartitionId(),
        managedPartitionDbValue.getAckedDistSeq(),
        managedPartitionDbValue.isSyncing(),
        managedPartitionDbValue.isAwaitingScaleUp());
  }

  @Override
  public QueueHead getPartitionQueueHead(final int partitionId) {
    partitionIdDbKey.wrapInt(partitionId);
    final List<QueueHead> holder = new ArrayList<>(1);
    partitionQueueColumnFamily.whileEqualPrefix(
        partitionIdDbKey,
        (key, value) -> {
          holder.add(
              new QueueHead(
                  key.getFirst().getValue(),
                  key.getSecond().getValue(),
                  value.getDistributeId(),
                  value.isCatchUpOnly()));
          return false;
        });
    return holder.isEmpty() ? null : holder.getFirst();
  }

  @Override
  public PartitionQueueStats getPartitionQueueStats(final int partitionId) {
    partitionIdDbKey.wrapInt(partitionId);
    final int[] count = {0};
    final long[] head = {-1L};
    partitionQueueColumnFamily.whileEqualPrefix(
        partitionIdDbKey,
        (key, _) -> {
          if (count[0] == 0) {
            head[0] = key.getSecond().getValue();
          }
          count[0]++;
          return true;
        });
    return new PartitionQueueStats(count[0], head[0]);
  }

  @Override
  public boolean hasQueueEntry(final int partitionId, final long distSeq) {
    partitionIdDbKey.wrapInt(partitionId);
    distSeqDbKey.wrapLong(distSeq);
    return partitionQueueColumnFamily.exists(queueCompositeDbKey);
  }

  @Override
  public List<QueueHead> getAllPartitionQueueHeads() {
    final Map<Integer, QueueHead> heads = new LinkedHashMap<>();
    partitionQueueColumnFamily.forEach(
        (key, value) -> {
          final int partitionId = key.getFirst().getValue();
          heads.computeIfAbsent(
              partitionId,
              pid ->
                  new QueueHead(
                      pid,
                      key.getSecond().getValue(),
                      value.getDistributeId(),
                      value.isCatchUpOnly()));
        });
    return new ArrayList<>(heads.values());
  }

  @Override
  public List<Long> findDistributionsBecomingEmptyOnRemove(final int partitionId) {
    final List<Long> result = new ArrayList<>();
    distributeIndexColumnFamily.forEach(
        entity -> {
          final List<Integer> remain = entity.getDistributeIndex();
          if (remain.size() == 1 && remain.getFirst() == partitionId) {
            result.add(entity.getDistributeId());
          }
        });
    return result;
  }

  @Override
  public List<Long> findDistributionsBecomingEmptyOnPruneUpTo(
      final int partitionId, final long maxDistSeq) {
    if (maxDistSeq <= 0L) {
      return List.of();
    }
    final List<Long> prunedDistIds = new ArrayList<>();
    partitionIdDbKey.wrapInt(partitionId);
    partitionQueueColumnFamily.whileEqualPrefix(
        partitionIdDbKey,
        (key, value) -> {
          final long seq = key.getSecond().getValue();
          if (seq > maxDistSeq) {
            return false;
          }
          if (!value.isCatchUpOnly()) {
            prunedDistIds.add(value.getDistributeId());
          }
          return true;
        });
    final List<Long> result = new ArrayList<>();
    for (final Long distributeId : prunedDistIds) {
      final List<Integer> remain = getDistributeRemainIndex(distributeId);
      if (remain.size() == 1 && remain.getFirst() == partitionId) {
        if (!result.contains(distributeId)) {
          result.add(distributeId);
        }
      }
    }
    return result;
  }

  @Override
  public long computeSafeGcWatermark(final long lastPersistedSnapshotDistSeq) {
    final long latest = getLatestDistSeq();
    final long[] minAcked = {Long.MAX_VALUE};
    final boolean[] hasManaged = {false};
    // 遍历全部台账行（含 awaitingScaleUp=true 预登记行，其 ackedDistSeq=0L 天然将安全水位钉在 0，冻结引导期 GC）
    managedPartitionColumnFamily.forEach(
        entity -> {
          hasManaged[0] = true;
          minAcked[0] = Math.min(minAcked[0], entity.getAckedDistSeq());
        });
    final long minManagedAcked = hasManaged[0] ? minAcked[0] : latest;
    return Math.min(minManagedAcked, Math.max(0L, lastPersistedSnapshotDistSeq));
  }
}
