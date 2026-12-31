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
package com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;

import com.anyilanxin.orcheng.bpm.parse.bpmn.BpmnFactory;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.*;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionEntity;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.ByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.MutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.DeploymentAndDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinitionType;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.cache.CaffeineStatsCounter;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import org.agrona.DirectBuffer;
import org.springframework.beans.factory.BeanFactory;

/**
 * BPMN 资源域仓储实现：流程定义与部署资源的读写。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BpmnResourceRepository implements MutableBpmnResourceRepository {
  private static final int LASTER_VERSION = -1;
  private final DeploymentAndDefinitionRepository deploymentAndDefinition;
  private final MutableByteArrayResourceRepository byteArrayResource;
  private final ProcessDefinitionRecord recordBuffer;
  // 公共部分
  private final StringType tenantIdDbKey;
  private final StringType processDefinitionKeyDbKey;
  // 流程定义基础信息
  private final ProcessDefinitionEntity entityDbValue;
  private final LongType processDefinitionIdDbKey;
  private final ColumnFamily<LongType, ProcessDefinitionEntity> processDefinitionColumnFamily;
  // 租户-流程定义-key:laster版本信息
  private final IntType processDefinitionVersionDbKey;
  private final CompositeKeyType<StringType, IntType> processDefinitionKeyVersionDbCompositeKey;
  private final TenantAwareKeyType<CompositeKeyType<StringType, IntType>>
      processDefinitionKeyVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, IntType>>, LongType>
      processDefinitionLasterVersionColumnFamily;

  private final TenantAwareKeyType<StringType> processDefinitionKeyLatestVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<StringType>, IntType>
      processDefinitionLasterLasterColumnFamily;

  private sealed interface CacheKey permits ById, ByIdAndTenant, ByKeyAndVersion {}

  private record ById(long processDefinitionId) implements CacheKey {}

  private record ByIdAndTenant(long processDefinitionId, String tenantId) implements CacheKey {}

  private record ByKeyAndVersion(String tenantId, String processDefinitionKey, int version)
      implements CacheKey {}

  private record LastRuntimeByKeyVersion(
      String tenantId,
      String processDefinitionKey,
      int version,
      ProcessDefinitionRuntime runtime) {}

  private final Cache<CacheKey, ProcessDefinitionRuntime> cache;
  private volatile ProcessDefinitionRuntime lastRuntimeById;
  private volatile LastRuntimeByKeyVersion lastRuntimeByKeyVersion;
  private final BpmnTransformer bpmnTransformer;
  private final MutableBusinessStatsRepository stats;

  public BpmnResourceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry) {
    this(
        db,
        transaction,
        splitRegister,
        beanFactory,
        meterRegistry,
        new BusinessStatsRepository(db, transaction));
  }

  public BpmnResourceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    byteArrayResource = new ByteArrayResourceRepository(db, transaction, splitRegister, stats);
    deploymentAndDefinition = new DeploymentAndDefinitionRepository(db, transaction, splitRegister);

    recordBuffer = new ProcessDefinitionRecord();
    // 公共部分
    tenantIdDbKey = new StringType();
    processDefinitionKeyDbKey = new StringType();
    // 流程定义基础信息
    entityDbValue = new ProcessDefinitionEntity();
    processDefinitionIdDbKey = new LongType();
    processDefinitionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.PROCESS_DEFINITION,
            transaction,
            processDefinitionIdDbKey,
            entityDbValue);
    processDefinitionVersionDbKey = new IntType();
    processDefinitionKeyVersionDbCompositeKey =
        new CompositeKeyType<>(processDefinitionKeyDbKey, processDefinitionVersionDbKey);
    // 租户-流程定义key
    processDefinitionKeyVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            processDefinitionKeyVersionDbCompositeKey,
            TenantAwareKeyType.PlacementType.PREFIX);
    processDefinitionLasterVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.PROCESS_DEFINITION_KEY_VERSION,
            transaction,
            processDefinitionKeyVersionDbTenantAwareKey,
            processDefinitionIdDbKey);

    processDefinitionKeyLatestVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, processDefinitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);

    processDefinitionLasterLasterColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.PROCESS_DEFINITION_KEY_LASTER_VERSION,
            transaction,
            processDefinitionKeyLatestVersionDbTenantAwareKey,
            processDefinitionVersionDbKey);

    final var cacheBuilder =
        Caffeine.newBuilder()
            .maximumSize(2000)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .expireAfterWrite(2, TimeUnit.HOURS);
    if (meterRegistry != null) {
      cacheBuilder.recordStats(
          () -> new CaffeineStatsCounter(meterRegistry, "process_definition_cache"));
    }
    cache = cacheBuilder.build();
    bpmnTransformer = BpmnFactory.createTransformer(beanFactory);
  }

  @Override
  public void save(final long key, final ProcessDefinitionRecord record) {
    final String tenantId = record.getTenantId();
    final String processKey = record.getProcessDefinitionKey();
    final int version = record.getProcessDefinitionVersion();

    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processKey);
    processDefinitionIdDbKey.wrapLong(key);
    final boolean existed = processDefinitionColumnFamily.exists(processDefinitionIdDbKey);
    entityDbValue.wrap(record);
    processDefinitionColumnFamily.put(processDefinitionIdDbKey, entityDbValue);

    // 具体版本索引
    processDefinitionVersionDbKey.wrapInt(version);
    processDefinitionLasterVersionColumnFamily.put(
        processDefinitionKeyVersionDbTenantAwareKey, processDefinitionIdDbKey);

    // 仅当 >= 当前最高版本时更新 LATEST 指针与版本号高水位（防止乱序分发回退）
    processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
    final boolean hadLatest =
        processDefinitionLasterVersionColumnFamily.exists(
            processDefinitionKeyVersionDbTenantAwareKey);
    final IntType currentMax =
        processDefinitionLasterLasterColumnFamily.get(
            processDefinitionKeyLatestVersionDbTenantAwareKey);
    if (currentMax == null || version >= currentMax.getValue()) {
      processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
      processDefinitionLasterVersionColumnFamily.put(
          processDefinitionKeyVersionDbTenantAwareKey, processDefinitionIdDbKey);
      processDefinitionVersionDbKey.wrapInt(version);
      processDefinitionLasterLasterColumnFamily.put(
          processDefinitionKeyLatestVersionDbTenantAwareKey, processDefinitionVersionDbKey);
      if (!hadLatest) {
        stats.addDelta(
            BUSINESS_RAFT_GLOBAL_SHARD,
            BusinessStatsDomain.PROCESS_DEFINITION,
            MutableBusinessStatsRepository.SUB_EXTRA_1,
            1L);
      }
    }
    if (!existed) {
      stats.addDelta(
          BUSINESS_RAFT_GLOBAL_SHARD,
          BusinessStatsDomain.PROCESS_DEFINITION,
          MutableBusinessStatsRepository.SUB_TOTAL,
          1L);
    }

    // 部署-定义关系
    deploymentAndDefinition.add(
        record.getDeploymentId(),
        record.getProcessDefinitionId(),
        DeploymentAndDefinitionType.PROCESS_DEFINITION);
    addCache(record);
  }

  @Override
  public int getVersion(final String processDefinitionKey, final String tenantId) {
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processDefinitionKey);
    if (processDefinitionLasterLasterColumnFamily.get(
            processDefinitionKeyLatestVersionDbTenantAwareKey)
        != null) {
      return processDefinitionVersionDbKey.getValue() + 1;
    } else {
      return 1;
    }
  }

  @Override
  public void delete(final long key) {
    processDefinitionIdDbKey.wrapLong(key);
    if (processDefinitionColumnFamily.get(processDefinitionIdDbKey) == null) {
      return;
    }
    // 先将主行元数据拷入局部变量，避免后续缓存失效或前缀扫描覆写复用缓冲
    final String tenantId = entityDbValue.getTenantId();
    final String processKey = entityDbValue.getProcessDefinitionKey();
    final int version = entityDbValue.getProcessDefinitionVersion();
    final long deploymentId = entityDbValue.getDeploymentId();

    removeCache(key, processKey, tenantId, version);

    // 删除具体版本索引、主行与部署关联（每一步均显式重设复用键）
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processKey);
    processDefinitionVersionDbKey.wrapInt(version);
    processDefinitionLasterVersionColumnFamily.delete(processDefinitionKeyVersionDbTenantAwareKey);
    processDefinitionIdDbKey.wrapLong(key);
    processDefinitionColumnFamily.delete(processDefinitionIdDbKey);
    deploymentAndDefinition.remove(deploymentId, key);
    stats.addDelta(
        BUSINESS_RAFT_GLOBAL_SHARD,
        BusinessStatsDomain.PROCESS_DEFINITION,
        MutableBusinessStatsRepository.SUB_TOTAL,
        -1L);

    // 仅当被删除的正是当前 LATEST(-1) 指针所指版本时，才按最大剩余活跃版本重建 LATEST(-1)；
    // 严禁回退或删除 PROCESS_DEFINITION_KEY_LASTER_VERSION 单调高水位
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processKey);
    processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
    final LongType latestId =
        processDefinitionLasterVersionColumnFamily.get(processDefinitionKeyVersionDbTenantAwareKey);
    if (latestId != null && latestId.getValue() == key) {
      processDefinitionLasterVersionColumnFamily.delete(
          processDefinitionKeyVersionDbTenantAwareKey);
      final Long maxVersionProcessDefinitionId =
          getMaxVersionProcessDefinitionId(tenantId, processKey);
      if (maxVersionProcessDefinitionId != null) {
        tenantIdDbKey.wrapString(tenantId);
        processDefinitionKeyDbKey.wrapString(processKey);
        processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
        processDefinitionIdDbKey.wrapLong(maxVersionProcessDefinitionId);
        processDefinitionLasterVersionColumnFamily.put(
            processDefinitionKeyVersionDbTenantAwareKey, processDefinitionIdDbKey);
      } else {
        stats.addDelta(
            BUSINESS_RAFT_GLOBAL_SHARD,
            BusinessStatsDomain.PROCESS_DEFINITION,
            MutableBusinessStatsRepository.SUB_EXTRA_1,
            -1L);
      }
    }
  }

  @Override
  public ProcessDefinitionRecord get(final long key) {
    processDefinitionIdDbKey.wrapLong(key);
    if (processDefinitionColumnFamily.get(processDefinitionIdDbKey) != null) {
      entityDbValue.unwrap(recordBuffer);
      final ResourceDefinitionRecord resourceDefinitionRecord =
          byteArrayResource.get(recordBuffer.getResourceDefinitionId());
      if (resourceDefinitionRecord != null) {
        final DirectBuffer resourceBuffer = resourceDefinitionRecord.getResourceBuffer();
        recordBuffer.setResource(resourceBuffer, 0, resourceBuffer.capacity());
      }
      return recordBuffer;
    }
    return null;
  }

  @Override
  public void whileRecord(
      final long startAfterId, final BiFunction<Long, ProcessDefinitionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      // whileTrue 起始键为含起点行语义，+1 起扫实现严格大于游标（long 键无中间值，续扫无重漏）
      processDefinitionIdDbKey.wrapLong(startAfterId + 1);
      processDefinitionColumnFamily.whileTrue(
          processDefinitionIdDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      processDefinitionColumnFamily.whileTrue(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  private Long getMaxVersionProcessDefinitionId(
      final String tenantId, final String processDefinitionKey) {
    final StringType dbTenantIdKey = new StringType();
    final StringType dbProcessDefinitionKey = new StringType();
    dbTenantIdKey.wrapString(tenantId);
    dbProcessDefinitionKey.wrapString(processDefinitionKey);
    final CompositeKeyType<StringType, StringType> tenantProcessDefinitionKey =
        new CompositeKeyType<>(dbTenantIdKey, dbProcessDefinitionKey);
    final AtomicLong lasterVersionProcessDefinitionId = new AtomicLong(-1);
    final AtomicInteger lasterVersion = new AtomicInteger(-1);
    processDefinitionLasterVersionColumnFamily.whileEqualPrefix(
        tenantProcessDefinitionKey,
        (dbCompositeKeyDbTenantAwareKey, dbLong) -> {
          final CompositeKeyType<StringType, IntType> dbStringDbIntDbCompositeKey =
              dbCompositeKeyDbTenantAwareKey.wrappedKey();
          final int candidateVersion = dbStringDbIntDbCompositeKey.getSecond().getValue();
          if (candidateVersion > lasterVersion.get()) {
            lasterVersion.set(candidateVersion);
            lasterVersionProcessDefinitionId.set(dbLong.getValue());
          }
        });
    if (lasterVersionProcessDefinitionId.get() == -1) {
      return null;
    } else {
      return lasterVersionProcessDefinitionId.get();
    }
  }

  @Override
  public void get(final long key, final DeploymentRecord record) {
    processDefinitionIdDbKey.wrapLong(key);
    if (processDefinitionColumnFamily.get(processDefinitionIdDbKey) != null) {
      final ProcessDefinitionRecord processDefinitionRecord = record.processDefinitions().add();
      entityDbValue.unwrap(processDefinitionRecord);
      addShardInfo(processDefinitionRecord);
    }
  }

  @Override
  public ProcessDefinitionRecord get(
      final String processDefinitionKey, final String tenantId, final int version) {
    processDefinitionKeyDbKey.wrapString(processDefinitionKey);
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionVersionDbKey.wrapInt(version);
    if (processDefinitionLasterVersionColumnFamily.get(processDefinitionKeyVersionDbTenantAwareKey)
        != null) {
      if (processDefinitionColumnFamily.get(processDefinitionIdDbKey) != null) {
        entityDbValue.unwrap(recordBuffer);
        addShardInfo(recordBuffer);
        return recordBuffer;
      }
    }
    return null;
  }

  private void addShardInfo(final ProcessDefinitionRecord definitionRecord) {
    final ResourceDefinitionRecord resourceDefinitionRecord =
        byteArrayResource.get(definitionRecord.getResourceDefinitionId());
    if (resourceDefinitionRecord == null) {
      return;
    }
    final DirectBuffer resourceBuffer = resourceDefinitionRecord.getResourceBuffer();
    final DirectBuffer checksumBuffer = resourceDefinitionRecord.getChecksumBuffer();
    definitionRecord.setResource(resourceBuffer, 0, resourceBuffer.capacity());
    definitionRecord.setChecksum(checksumBuffer, 0, checksumBuffer.capacity());
  }

  @Override
  public ProcessDefinitionRecord get(final String processDefinitionKey, final String tenantId) {
    return get(processDefinitionKey, tenantId, -1);
  }

  @Override
  public void update(final long key, final ProcessDefinitionRecord record) {
    processDefinitionIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    processDefinitionColumnFamily.put(processDefinitionIdDbKey, entityDbValue);
    addCache(record);
  }

  @Override
  public ProcessDefinitionRuntime getRuntime(
      final String processDefinitionKey, final String tenantId, final int version) {
    final LastRuntimeByKeyVersion fast = lastRuntimeByKeyVersion;
    if (fast != null
        && fast.version() == version
        && java.util.Objects.equals(fast.processDefinitionKey(), processDefinitionKey)
        && java.util.Objects.equals(fast.tenantId(), tenantId)) {
      return fast.runtime();
    }
    final CacheKey cacheKey = new ByKeyAndVersion(tenantId, processDefinitionKey, version);
    final ProcessDefinitionRuntime ifPresent = cache.getIfPresent(cacheKey);
    if (ifPresent == null) {
      final ProcessDefinitionRecord processDefinitionRecord =
          get(processDefinitionKey, tenantId, version);
      if (processDefinitionRecord != null) {
        final ProcessDefinitionRuntime runtime = addCache(processDefinitionRecord);
        if (runtime != null) {
          lastRuntimeByKeyVersion =
              new LastRuntimeByKeyVersion(tenantId, processDefinitionKey, version, runtime);
        }
        return runtime;
      }
    } else {
      lastRuntimeByKeyVersion =
          new LastRuntimeByKeyVersion(tenantId, processDefinitionKey, version, ifPresent);
    }
    return ifPresent;
  }

  @Override
  public ProcessDefinitionRuntime getRuntimeByDeployment(
      final long deploymentId, final String processDefinitionKey) {
    final List<Long> processDefinitionIds =
        deploymentAndDefinition.get(deploymentId, DeploymentAndDefinitionType.PROCESS_DEFINITION);
    if (processDefinitionIds.isEmpty()) {
      return null;
    } else {
      for (final Long processDefinitionId : processDefinitionIds) {
        final ProcessDefinitionRecord processDefinitionRecord = get(processDefinitionId);
        if (processDefinitionRecord != null
            && processDefinitionRecord.getProcessDefinitionKey().equals(processDefinitionKey)) {
          return getRuntime(processDefinitionRecord.getProcessDefinitionId());
        }
      }
    }
    return null;
  }

  @Override
  public ProcessDefinitionRuntime getRuntime(
      final long processDefinitionId, final String tenantId) {
    final ProcessDefinitionRuntime fast = lastRuntimeById;
    if (fast != null
        && fast.processDefinition().getProcessDefinitionId() == processDefinitionId
        && java.util.Objects.equals(tenantId, fast.processDefinition().getTenantId())) {
      return fast;
    }
    final CacheKey cacheKey = new ByIdAndTenant(processDefinitionId, tenantId);
    final ProcessDefinitionRuntime ifPresent = cache.getIfPresent(cacheKey);
    if (ifPresent == null) {
      final ProcessDefinitionRecord processDefinitionRecord = get(processDefinitionId);
      if (processDefinitionRecord != null
          && processDefinitionRecord.getTenantId().equals(tenantId)) {
        return addCache(processDefinitionRecord);
      }
    } else {
      lastRuntimeById = ifPresent;
    }
    return ifPresent;
  }

  @Override
  public ProcessDefinitionRuntime getRuntime(final long processDefinitionId) {
    final ProcessDefinitionRuntime fast = lastRuntimeById;
    if (fast != null && fast.processDefinition().getProcessDefinitionId() == processDefinitionId) {
      return fast;
    }
    final ProcessDefinitionRuntime ifPresent = cache.getIfPresent(new ById(processDefinitionId));
    if (ifPresent == null) {
      final ProcessDefinitionRecord processDefinitionRecord = get(processDefinitionId);
      if (processDefinitionRecord != null) {
        return addCache(processDefinitionRecord);
      }
    } else {
      lastRuntimeById = ifPresent;
    }
    return ifPresent;
  }

  private ProcessDefinitionRuntime addCache(final ProcessDefinitionRecord record) {
    final List<BpmnProcess> executableProcesses =
        bpmnTransformer.transformDefinitions(record.getResource());
    final Optional<BpmnProcess> first =
        executableProcesses.stream()
            .filter(v -> v.getId().equals(record.getProcessDefinitionKey()))
            .findFirst();
    if (first.isPresent()) {
      // 必须存入独立快照副本，避免复用 recordBuffer 在后续 get() 时跨租户/跨定义串改缓存内容
      final ProcessDefinitionRecord snapshot = record.copy();
      final ProcessDefinitionRuntime runtime = new ProcessDefinitionRuntime(first.get(), snapshot);
      cache.put(new ByIdAndTenant(record.getProcessDefinitionId(), record.getTenantId()), runtime);
      cache.put(new ById(record.getProcessDefinitionId()), runtime);
      lastRuntimeById = runtime;
      lastRuntimeByKeyVersion = null;
      cache.put(
          new ByKeyAndVersion(
              record.getTenantId(),
              record.getProcessDefinitionKey(),
              record.getProcessDefinitionVersion()),
          runtime);

      tenantIdDbKey.wrapString(record.getTenantId());
      processDefinitionKeyDbKey.wrapString(record.getProcessDefinitionKey());
      processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
      final LongType dbLong =
          processDefinitionLasterVersionColumnFamily.get(
              processDefinitionKeyVersionDbTenantAwareKey);
      if (dbLong != null && dbLong.getValue() == record.getProcessDefinitionId()) {
        cache.put(
            new ByKeyAndVersion(
                record.getTenantId(), record.getProcessDefinitionKey(), LASTER_VERSION),
            runtime);
      }
      return runtime;
    }
    return null;
  }

  private void removeCache(
      final long processDefinitionId,
      final String processDefinitionKey,
      final String tenantId,
      final int version) {
    final ProcessDefinitionRuntime fast = lastRuntimeById;
    if (fast != null && fast.processDefinition().getProcessDefinitionId() == processDefinitionId) {
      lastRuntimeById = null;
    }
    lastRuntimeByKeyVersion = null;
    cache.invalidate(new ByIdAndTenant(processDefinitionId, tenantId));
    cache.invalidate(new ByKeyAndVersion(tenantId, processDefinitionKey, version));
    cache.invalidate(new ById(processDefinitionId));
    tenantIdDbKey.wrapString(tenantId);
    processDefinitionKeyDbKey.wrapString(processDefinitionKey);
    processDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
    final LongType dbLong =
        processDefinitionLasterVersionColumnFamily.get(processDefinitionKeyVersionDbTenantAwareKey);
    if (dbLong != null && dbLong.getValue() == processDefinitionId) {
      cache.invalidate(new ByKeyAndVersion(tenantId, processDefinitionKey, LASTER_VERSION));
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {}
}
