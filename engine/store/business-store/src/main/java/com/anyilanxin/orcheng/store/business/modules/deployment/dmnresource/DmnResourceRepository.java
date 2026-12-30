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
package com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.DmnTransformer;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.CompositeKeyType;
import com.anyilanxin.orcheng.store.business.core.types.IntType;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.core.types.StringType;
import com.anyilanxin.orcheng.store.business.core.types.TenantAwareKeyType;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.ByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.MutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.DeploymentAndDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinitionType;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.record.DecisionDefinitionEntity;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.record.DecisionRequirementDefinitionEntity;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.cache.CaffeineStatsCounter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import org.agrona.DirectBuffer;
import org.springframework.beans.factory.BeanFactory;

/**
 * DMN 资源域仓储实现：决策定义与决策需求定义的读写、索引维护与 DRG 编译缓存。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DmnResourceRepository implements MutableDmnResourceRepository {
  private static final int LATEST_VERSION = -1;

  private final DeploymentAndDefinitionRepository deploymentAndDefinition;
  private final MutableByteArrayResourceRepository byteArrayResource;
  private final BeanFactory beanFactory;
  private volatile DmnTransformer dmnTransformer;

  private final DecisionDefinitionRecord decisionRecordBuffer = new DecisionDefinitionRecord();
  private final DecisionRequirementDefinitionRecord drdRecordBuffer =
      new DecisionRequirementDefinitionRecord();

  // 公共复用 key
  private final StringType tenantIdDbKey = new StringType();
  private final StringType definitionKeyDbKey = new StringType();
  private final StringType versionTagDbKey = new StringType();
  private final IntType versionDbKey = new IntType();
  private final LongType idDbKey = new LongType();

  // DecisionDefinition 列族（61-64）
  private final DecisionDefinitionEntity decisionEntityValue = new DecisionDefinitionEntity();
  private final ColumnFamily<LongType, DecisionDefinitionEntity> decisionColumnFamily;
  private final TenantAwareKeyType<CompositeKeyType<StringType, IntType>>
      decisionKeyVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, IntType>>, LongType>
      decisionKeyVersionColumnFamily;
  private final TenantAwareKeyType<StringType> decisionKeyLatestVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<StringType>, IntType>
      decisionLatestVersionColumnFamily;
  private final TenantAwareKeyType<CompositeKeyType<StringType, StringType>>
      decisionKeyVersionTagDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, StringType>>, LongType>
      decisionKeyVersionTagColumnFamily;

  // DecisionRequirementDefinition 列族（65-67）
  private final DecisionRequirementDefinitionEntity drdEntityValue =
      new DecisionRequirementDefinitionEntity();
  private final ColumnFamily<LongType, DecisionRequirementDefinitionEntity> drdColumnFamily;
  private final TenantAwareKeyType<CompositeKeyType<StringType, IntType>>
      drdKeyVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, IntType>>, LongType>
      drdKeyVersionColumnFamily;
  private final TenantAwareKeyType<StringType> drdKeyLatestVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<StringType>, IntType> drdLatestVersionColumnFamily;

  // DRG 编译产物缓存（key = drdId）
  private final Cache<Long, DmnDecisionRequirementsGraph> drgCache;

  public DmnResourceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry) {
    this.byteArrayResource = new ByteArrayResourceRepository(db, transaction, splitRegister);
    this.deploymentAndDefinition =
        new DeploymentAndDefinitionRepository(db, transaction, splitRegister);
    this.beanFactory = beanFactory;

    // DecisionDefinition (61-64)
    decisionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_DEFINITION,
            transaction,
            idDbKey,
            decisionEntityValue);
    decisionKeyVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            new CompositeKeyType<>(definitionKeyDbKey, versionDbKey),
            TenantAwareKeyType.PlacementType.PREFIX);
    decisionKeyVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_DEFINITION_KEY_VERSION,
            transaction,
            decisionKeyVersionDbTenantAwareKey,
            idDbKey);
    decisionKeyLatestVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, definitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);
    decisionLatestVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_DEFINITION_KEY_LASTER_VERSION,
            transaction,
            decisionKeyLatestVersionDbTenantAwareKey,
            versionDbKey);
    decisionKeyVersionTagDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            new CompositeKeyType<>(definitionKeyDbKey, versionTagDbKey),
            TenantAwareKeyType.PlacementType.PREFIX);
    decisionKeyVersionTagColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_DEFINITION_KEY_VERSION_TAG,
            transaction,
            decisionKeyVersionTagDbTenantAwareKey,
            idDbKey);

    // DecisionRequirementDefinition (65-67)
    drdColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_REQUIREMENT_DEFINITION,
            transaction,
            idDbKey,
            drdEntityValue);
    drdKeyVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            new CompositeKeyType<>(definitionKeyDbKey, versionDbKey),
            TenantAwareKeyType.PlacementType.PREFIX);
    drdKeyVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_REQUIREMENT_DEFINITION_KEY_VERSION,
            transaction,
            drdKeyVersionDbTenantAwareKey,
            idDbKey);
    drdKeyLatestVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, definitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);
    drdLatestVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DECISION_REQUIREMENT_DEFINITION_KEY_LASTER_VERSION,
            transaction,
            drdKeyLatestVersionDbTenantAwareKey,
            versionDbKey);

    final var cacheBuilder =
        Caffeine.newBuilder()
            .maximumSize(2000)
            .expireAfterAccess(30, TimeUnit.MINUTES)
            .expireAfterWrite(2, TimeUnit.HOURS);
    if (meterRegistry != null) {
      cacheBuilder.recordStats(() -> new CaffeineStatsCounter(meterRegistry, "dmn_drg_cache"));
    }
    this.drgCache = cacheBuilder.build();
  }

  @Override
  public void saveDecision(final long key, final DecisionDefinitionRecord record) {
    final String tenantId = record.getTenantId();
    final String decisionKey = record.getDecisionDefinitionKey();
    final int version = record.getDecisionDefinitionVersion();
    final String versionTag = record.getVersionTag();

    idDbKey.wrapLong(key);
    decisionEntityValue.wrap(record);
    decisionColumnFamily.put(idDbKey, decisionEntityValue);

    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionKey);

    // 具体版本索引
    versionDbKey.wrapInt(version);
    decisionKeyVersionColumnFamily.put(decisionKeyVersionDbTenantAwareKey, idDbKey);

    // 更新最高版本号与 LATEST 指针（仅当 >= 当前最高版本，防止乱序分发回退）
    final IntType currentMax =
        decisionLatestVersionColumnFamily.get(decisionKeyLatestVersionDbTenantAwareKey);
    if (currentMax == null || version >= currentMax.getValue()) {
      versionDbKey.wrapInt(LATEST_VERSION);
      decisionKeyVersionColumnFamily.put(decisionKeyVersionDbTenantAwareKey, idDbKey);
      versionDbKey.wrapInt(version);
      decisionLatestVersionColumnFamily.put(decisionKeyLatestVersionDbTenantAwareKey, versionDbKey);
    }

    // versionTag 索引（仅非空标签）
    if (versionTag != null && !versionTag.isBlank()) {
      versionTagDbKey.wrapString(versionTag);
      decisionKeyVersionTagColumnFamily.put(decisionKeyVersionTagDbTenantAwareKey, idDbKey);
    }

    deploymentAndDefinition.add(
        record.getDeploymentId(), key, DeploymentAndDefinitionType.DECISION_DEFINITION);
  }

  @Override
  public void updateDecision(final long key, final DecisionDefinitionRecord record) {
    idDbKey.wrapLong(key);
    decisionEntityValue.wrap(record);
    decisionColumnFamily.put(idDbKey, decisionEntityValue);
    if (record.getDecisionRequirementDefinitionId() > 0) {
      drgCache.invalidate(record.getDecisionRequirementDefinitionId());
    }
  }

  @Override
  public void deleteDecision(final long key) {
    idDbKey.wrapLong(key);
    if (decisionColumnFamily.get(idDbKey) == null) {
      return;
    }
    decisionEntityValue.unwrap(decisionRecordBuffer);
    final String tenantId = decisionRecordBuffer.getTenantId();
    final String decisionKey = decisionRecordBuffer.getDecisionDefinitionKey();
    final int version = decisionRecordBuffer.getDecisionDefinitionVersion();
    final String versionTag = decisionRecordBuffer.getVersionTag();
    final long deploymentId = decisionRecordBuffer.getDeploymentId();
    final long drdId = decisionRecordBuffer.getDecisionRequirementDefinitionId();

    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionKey);

    versionDbKey.wrapInt(version);
    decisionKeyVersionColumnFamily.delete(decisionKeyVersionDbTenantAwareKey);
    decisionColumnFamily.delete(idDbKey);
    deploymentAndDefinition.remove(deploymentId, key);

    // 若删除的是当前 LATEST 指针指向的版本，则回退到剩余最高版本
    versionDbKey.wrapInt(LATEST_VERSION);
    final LongType latestId =
        decisionKeyVersionColumnFamily.get(decisionKeyVersionDbTenantAwareKey);
    if (latestId != null && latestId.getValue() == key) {
      decisionKeyVersionColumnFamily.delete(decisionKeyVersionDbTenantAwareKey);
      final long[] maxRemainingId = {-1L};
      final int[] maxRemainingVersion = {-1};
      decisionKeyVersionColumnFamily.whileEqualPrefix(
          new CompositeKeyType<>(wrapCopy(tenantId), wrapCopy(decisionKey)),
          (compositeKey, id) -> {
            final int candidateVersion = compositeKey.wrappedKey().getSecond().getValue();
            if (candidateVersion > maxRemainingVersion[0]) {
              maxRemainingVersion[0] = candidateVersion;
              maxRemainingId[0] = id.getValue();
            }
          });
      if (maxRemainingId[0] != -1L) {
        // 仅回退 LATEST 指针，不回退版本号高水位（防止重部署复用已删除版本号与 sink 历史记录冲突）
        tenantIdDbKey.wrapString(tenantId);
        definitionKeyDbKey.wrapString(decisionKey);
        versionDbKey.wrapInt(LATEST_VERSION);
        idDbKey.wrapLong(maxRemainingId[0]);
        decisionKeyVersionColumnFamily.put(decisionKeyVersionDbTenantAwareKey, idDbKey);
      }
    }

    // 若删除的是当前 versionTag 指针指向的版本，则回退到剩余同 tag 最高版本
    if (versionTag != null && !versionTag.isBlank()) {
      tenantIdDbKey.wrapString(tenantId);
      definitionKeyDbKey.wrapString(decisionKey);
      versionTagDbKey.wrapString(versionTag);
      final LongType taggedId =
          decisionKeyVersionTagColumnFamily.get(decisionKeyVersionTagDbTenantAwareKey);
      if (taggedId != null && taggedId.getValue() == key) {
        decisionKeyVersionTagColumnFamily.delete(decisionKeyVersionTagDbTenantAwareKey);
        final long[] maxTaggedId = {-1L};
        final int[] maxTaggedVersion = {-1};
        final LongType lookupId = new LongType();
        decisionKeyVersionColumnFamily.whileEqualPrefix(
            new CompositeKeyType<>(wrapCopy(tenantId), wrapCopy(decisionKey)),
            (compositeKey, id) -> {
              final int candidateVersion = compositeKey.wrappedKey().getSecond().getValue();
              if (candidateVersion <= maxTaggedVersion[0]) {
                return;
              }
              lookupId.wrapLong(id.getValue());
              if (decisionColumnFamily.get(lookupId) != null
                  && versionTag.equals(decisionEntityValue.getVersionTag())) {
                maxTaggedVersion[0] = candidateVersion;
                maxTaggedId[0] = id.getValue();
              }
            });
        if (maxTaggedId[0] != -1L) {
          tenantIdDbKey.wrapString(tenantId);
          definitionKeyDbKey.wrapString(decisionKey);
          versionTagDbKey.wrapString(versionTag);
          idDbKey.wrapLong(maxTaggedId[0]);
          decisionKeyVersionTagColumnFamily.put(decisionKeyVersionTagDbTenantAwareKey, idDbKey);
        }
      }
    }

    if (drdId > 0) {
      drgCache.invalidate(drdId);
    }
  }

  @Override
  public DecisionDefinitionRecord getDecision(final long key) {
    idDbKey.wrapLong(key);
    if (decisionColumnFamily.get(idDbKey) != null) {
      decisionEntityValue.unwrap(decisionRecordBuffer);
      attachResource(decisionRecordBuffer);
      return decisionRecordBuffer;
    }
    return null;
  }

  @Override
  public void getDecision(final long key, final DeploymentRecord record) {
    idDbKey.wrapLong(key);
    if (decisionColumnFamily.get(idDbKey) != null) {
      final DecisionDefinitionRecord target = record.decisionDefinitions().add();
      decisionEntityValue.unwrap(target);
      attachResource(target);
    }
  }

  @Override
  public int getDecisionVersion(final String decisionDefinitionKey, final String tenantId) {
    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionDefinitionKey);
    final IntType current =
        decisionLatestVersionColumnFamily.get(decisionKeyLatestVersionDbTenantAwareKey);
    return current != null ? current.getValue() + 1 : 1;
  }

  @Override
  public DecisionDefinitionRecord getLatestDecisionByKey(
      final String tenantId, final String decisionKey) {
    return getDecisionByKeyAndVersion(tenantId, decisionKey, LATEST_VERSION);
  }

  @Override
  public DecisionDefinitionRecord getDecisionByKeyAndVersion(
      final String tenantId, final String decisionKey, final int version) {
    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionKey);
    versionDbKey.wrapInt(version);
    final LongType foundId = decisionKeyVersionColumnFamily.get(decisionKeyVersionDbTenantAwareKey);
    if (foundId == null) {
      return null;
    }
    return getDecision(foundId.getValue());
  }

  @Override
  public DecisionDefinitionRecord getDecisionByKeyAndVersionTag(
      final String tenantId, final String decisionKey, final String versionTag) {
    if (versionTag == null || versionTag.isBlank()) {
      return null;
    }
    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionKey);
    versionTagDbKey.wrapString(versionTag);
    final LongType foundId =
        decisionKeyVersionTagColumnFamily.get(decisionKeyVersionTagDbTenantAwareKey);
    if (foundId == null) {
      return null;
    }
    return getDecision(foundId.getValue());
  }

  @Override
  public DecisionDefinitionRecord getDecisionByDeploymentAndKey(
      final long deploymentId, final String decisionKey) {
    final List<Long> decisionIds =
        deploymentAndDefinition.get(deploymentId, DeploymentAndDefinitionType.DECISION_DEFINITION);
    for (final Long decisionId : decisionIds) {
      final DecisionDefinitionRecord record = getDecision(decisionId);
      if (record != null && decisionKey.equals(record.getDecisionDefinitionKey())) {
        return record;
      }
    }
    return null;
  }

  @Override
  public List<DecisionDefinitionRecord> getDecisionsByRequirementId(final long drdId) {
    idDbKey.wrapLong(drdId);
    if (drdColumnFamily.get(idDbKey) == null) {
      return List.of();
    }
    final long deploymentId = drdEntityValue.getDeploymentId();
    final List<Long> decisionIds =
        deploymentAndDefinition.get(deploymentId, DeploymentAndDefinitionType.DECISION_DEFINITION);
    if (decisionIds.isEmpty()) {
      return List.of();
    }
    final List<DecisionDefinitionRecord> matched = new ArrayList<>(decisionIds.size());
    for (final Long decisionId : decisionIds) {
      idDbKey.wrapLong(decisionId);
      if (decisionColumnFamily.get(idDbKey) != null
          && decisionEntityValue.getDecisionRequirementDefinitionId() == drdId) {
        final DecisionDefinitionRecord copy = new DecisionDefinitionRecord();
        decisionEntityValue.unwrap(copy);
        attachResource(copy);
        matched.add(copy);
      }
    }
    return matched;
  }

  @Override
  public void whileDecisionRecord(
      final long startAfterId, final BiFunction<Long, DecisionDefinitionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      idDbKey.wrapLong(startAfterId + 1);
      decisionColumnFamily.whileTrue(
          idDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(decisionRecordBuffer)));
    } else {
      decisionColumnFamily.whileTrue(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(decisionRecordBuffer)));
    }
  }

  @Override
  public void saveDecisionRequirement(
      final long key, final DecisionRequirementDefinitionRecord record) {
    final String tenantId = record.getTenantId();
    final String drdKey = record.getDecisionRequirementDefinitionKey();
    final int version = record.getDecisionRequirementsVersion();

    idDbKey.wrapLong(key);
    drdEntityValue.wrap(record);
    drdColumnFamily.put(idDbKey, drdEntityValue);

    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(drdKey);

    // 具体版本索引
    versionDbKey.wrapInt(version);
    drdKeyVersionColumnFamily.put(drdKeyVersionDbTenantAwareKey, idDbKey);

    // 更新最高版本号与 LATEST 指针（仅当 >= 当前最高版本）
    final IntType currentMax =
        drdLatestVersionColumnFamily.get(drdKeyLatestVersionDbTenantAwareKey);
    if (currentMax == null || version >= currentMax.getValue()) {
      versionDbKey.wrapInt(LATEST_VERSION);
      drdKeyVersionColumnFamily.put(drdKeyVersionDbTenantAwareKey, idDbKey);
      versionDbKey.wrapInt(version);
      drdLatestVersionColumnFamily.put(drdKeyLatestVersionDbTenantAwareKey, versionDbKey);
    }

    deploymentAndDefinition.add(
        record.getDeploymentId(), key, DeploymentAndDefinitionType.DECISION_REQUIREMENT_DEFINITION);
  }

  @Override
  public void updateDecisionRequirement(
      final long key, final DecisionRequirementDefinitionRecord record) {
    idDbKey.wrapLong(key);
    drdEntityValue.wrap(record);
    drdColumnFamily.put(idDbKey, drdEntityValue);
    drgCache.invalidate(key);
  }

  @Override
  public void deleteDecisionRequirement(final long key) {
    idDbKey.wrapLong(key);
    if (drdColumnFamily.get(idDbKey) == null) {
      return;
    }
    drdEntityValue.unwrap(drdRecordBuffer);
    final String tenantId = drdRecordBuffer.getTenantId();
    final String drdKey = drdRecordBuffer.getDecisionRequirementDefinitionKey();
    final int version = drdRecordBuffer.getDecisionRequirementsVersion();
    final long deploymentId = drdRecordBuffer.getDeploymentId();

    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(drdKey);

    versionDbKey.wrapInt(version);
    drdKeyVersionColumnFamily.delete(drdKeyVersionDbTenantAwareKey);
    drdColumnFamily.delete(idDbKey);
    deploymentAndDefinition.remove(deploymentId, key);

    versionDbKey.wrapInt(LATEST_VERSION);
    final LongType latestId = drdKeyVersionColumnFamily.get(drdKeyVersionDbTenantAwareKey);
    if (latestId != null && latestId.getValue() == key) {
      drdKeyVersionColumnFamily.delete(drdKeyVersionDbTenantAwareKey);
      final long[] maxRemainingId = {-1L};
      final int[] maxRemainingVersion = {-1};
      drdKeyVersionColumnFamily.whileEqualPrefix(
          new CompositeKeyType<>(wrapCopy(tenantId), wrapCopy(drdKey)),
          (compositeKey, id) -> {
            final int candidateVersion = compositeKey.wrappedKey().getSecond().getValue();
            if (candidateVersion > maxRemainingVersion[0]) {
              maxRemainingVersion[0] = candidateVersion;
              maxRemainingId[0] = id.getValue();
            }
          });
      if (maxRemainingId[0] != -1L) {
        // 仅回退 LATEST 指针，不回退版本号高水位（防止重部署复用已删除版本号与 sink 历史记录冲突）
        tenantIdDbKey.wrapString(tenantId);
        definitionKeyDbKey.wrapString(drdKey);
        versionDbKey.wrapInt(LATEST_VERSION);
        idDbKey.wrapLong(maxRemainingId[0]);
        drdKeyVersionColumnFamily.put(drdKeyVersionDbTenantAwareKey, idDbKey);
      }
    }

    drgCache.invalidate(key);
  }

  @Override
  public DecisionRequirementDefinitionRecord getDecisionRequirement(final long key) {
    idDbKey.wrapLong(key);
    if (drdColumnFamily.get(idDbKey) != null) {
      drdEntityValue.unwrap(drdRecordBuffer);
      attachResource(drdRecordBuffer);
      return drdRecordBuffer;
    }
    return null;
  }

  @Override
  public void getDecisionRequirement(final long key, final DeploymentRecord record) {
    idDbKey.wrapLong(key);
    if (drdColumnFamily.get(idDbKey) != null) {
      final DecisionRequirementDefinitionRecord target =
          record.decisionRequirementDefinitions().add();
      drdEntityValue.unwrap(target);
      attachResource(target);
    }
  }

  @Override
  public int getDecisionRequirementVersion(
      final String decisionRequirementDefinitionKey, final String tenantId) {
    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(decisionRequirementDefinitionKey);
    final IntType current = drdLatestVersionColumnFamily.get(drdKeyLatestVersionDbTenantAwareKey);
    return current != null ? current.getValue() + 1 : 1;
  }

  @Override
  public DecisionRequirementDefinitionRecord getLatestDecisionRequirementByKey(
      final String tenantId, final String drdKey) {
    return getDecisionRequirementByKeyAndVersion(tenantId, drdKey, LATEST_VERSION);
  }

  @Override
  public DecisionRequirementDefinitionRecord getDecisionRequirementByKeyAndVersion(
      final String tenantId, final String drdKey, final int version) {
    tenantIdDbKey.wrapString(tenantId);
    definitionKeyDbKey.wrapString(drdKey);
    versionDbKey.wrapInt(version);
    final LongType foundId = drdKeyVersionColumnFamily.get(drdKeyVersionDbTenantAwareKey);
    if (foundId == null) {
      return null;
    }
    return getDecisionRequirement(foundId.getValue());
  }

  @Override
  public DmnDecisionRequirementsGraph getRuntime(final long decisionRequirementDefinitionId) {
    final DmnDecisionRequirementsGraph cached =
        drgCache.getIfPresent(decisionRequirementDefinitionId);
    if (cached != null) {
      return cached;
    }
    final DecisionRequirementDefinitionRecord drd =
        getDecisionRequirement(decisionRequirementDefinitionId);
    if (drd == null) {
      return null;
    }
    final byte[] resourceBytes = drd.getResource();
    if (resourceBytes == null || resourceBytes.length == 0) {
      return null;
    }
    final DmnDecisionRequirementsGraph drg =
        getOrCreateTransformer().transformDefinitions(resourceBytes);
    drgCache.put(decisionRequirementDefinitionId, drg);
    return drg;
  }

  @Override
  public void whileDecisionRequirementRecord(
      final long startAfterId,
      final BiFunction<Long, DecisionRequirementDefinitionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      idDbKey.wrapLong(startAfterId + 1);
      drdColumnFamily.whileTrue(
          idDbKey, (key, value) -> callback.apply(key.getValue(), value.unwrap(drdRecordBuffer)));
    } else {
      drdColumnFamily.whileTrue(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(drdRecordBuffer)));
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {}

  private DmnTransformer getOrCreateTransformer() {
    DmnTransformer local = dmnTransformer;
    if (local == null) {
      synchronized (this) {
        local = dmnTransformer;
        if (local == null) {
          local = new DmnTransformer(ScriptEngineFactory.createScriptEngine(beanFactory));
          dmnTransformer = local;
        }
      }
    }
    return local;
  }

  private void attachResource(final DecisionDefinitionRecord record) {
    final ResourceDefinitionRecord resource =
        byteArrayResource.get(record.getResourceDefinitionId());
    if (resource != null) {
      final DirectBuffer resourceBuffer = resource.getResourceBuffer();
      final DirectBuffer checksumBuffer = resource.getChecksumBuffer();
      record.setResource(resourceBuffer, 0, resourceBuffer.capacity());
      record.setChecksum(checksumBuffer, 0, checksumBuffer.capacity());
    }
  }

  private void attachResource(final DecisionRequirementDefinitionRecord record) {
    final ResourceDefinitionRecord resource =
        byteArrayResource.get(record.getResourceDefinitionId());
    if (resource != null) {
      final DirectBuffer resourceBuffer = resource.getResourceBuffer();
      final DirectBuffer checksumBuffer = resource.getChecksumBuffer();
      record.setResource(resourceBuffer, 0, resourceBuffer.capacity());
      record.setChecksum(checksumBuffer, 0, checksumBuffer.capacity());
    }
  }

  private static StringType wrapCopy(final String value) {
    final StringType type = new StringType();
    type.wrapString(value);
    return type;
  }
}
