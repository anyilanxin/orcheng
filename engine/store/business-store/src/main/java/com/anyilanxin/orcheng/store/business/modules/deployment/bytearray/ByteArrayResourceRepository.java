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
package com.anyilanxin.orcheng.store.business.modules.deployment.bytearray;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.BUSINESS_RAFT_GLOBAL_SHARD;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceType;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.record.ResourceDefinitionEntity;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.DeploymentAndDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinitionType;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsDomain;
import com.anyilanxin.orcheng.store.business.modules.stats.BusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 字节资源域仓储实现：部署资源内容的读写。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ByteArrayResourceRepository implements MutableByteArrayResourceRepository {
  private final LongType resourceDefinitionIdDbKey;
  private final ResourceDefinitionRecord recordBuffer;
  private final ResourceDefinitionEntity entityDbValue;
  private final DeploymentAndDefinitionRepository deploymentAndDefinition;
  private final ColumnFamily<LongType, ResourceDefinitionEntity> deploymentAndDefinitionFamily;
  private final MutableBusinessStatsRepository stats;

  public ByteArrayResourceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    this(db, transaction, splitRegister, new BusinessStatsRepository(db, transaction));
  }

  public ByteArrayResourceRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableBusinessStatsRepository stats) {
    this.stats = stats;
    deploymentAndDefinition = new DeploymentAndDefinitionRepository(db, transaction, splitRegister);
    entityDbValue = new ResourceDefinitionEntity();
    resourceDefinitionIdDbKey = new LongType();
    recordBuffer = new ResourceDefinitionRecord();
    deploymentAndDefinitionFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.RESOURCE_DEFINITION,
            transaction,
            resourceDefinitionIdDbKey,
            entityDbValue);
  }

  @Override
  public void save(final long key, final ResourceDefinitionRecord record) {
    upsert(key, record, true);
  }

  @Override
  public void update(final long key, final ResourceDefinitionRecord record) {
    upsert(key, record, false);
  }

  private void upsert(
      final long key, final ResourceDefinitionRecord record, final boolean linkDeployment) {
    resourceDefinitionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    final ResourceDefinitionEntity existing =
        deploymentAndDefinitionFamily.get(resourceDefinitionIdDbKey);
    final boolean wasTemplate =
        existing != null && existing.getResourceType() == ResourceType.TEMPLATE;
    final boolean isTemplate = record.getResourceType() == ResourceType.TEMPLATE;
    entityDbValue.wrap(record);
    deploymentAndDefinitionFamily.put(resourceDefinitionIdDbKey, entityDbValue);

    if (linkDeployment) {
      deploymentAndDefinition.add(
          record.getDeploymentId(),
          record.getResourceDefinitionId(),
          DeploymentAndDefinitionType.RESOURCE_DEFINITION);
    }
    if (!wasTemplate && isTemplate) {
      stats.addDelta(
          BUSINESS_RAFT_GLOBAL_SHARD,
          BusinessStatsDomain.TEMPLATE,
          MutableBusinessStatsRepository.SUB_TOTAL,
          1L);
    } else if (wasTemplate && !isTemplate) {
      stats.addDelta(
          BUSINESS_RAFT_GLOBAL_SHARD,
          BusinessStatsDomain.TEMPLATE,
          MutableBusinessStatsRepository.SUB_TOTAL,
          -1L);
    }
  }

  @Override
  public void delete(final long key) {
    resourceDefinitionIdDbKey.wrapLong(key);
    entityDbValue.reset();
    if (deploymentAndDefinitionFamily.get(resourceDefinitionIdDbKey) != null) {
      final boolean wasTemplate = entityDbValue.getResourceType() == ResourceType.TEMPLATE;
      final long deploymentId = entityDbValue.getDeploymentId();
      final long resourceId = entityDbValue.getResourceDefinitionId();
      deploymentAndDefinitionFamily.delete(resourceDefinitionIdDbKey);
      deploymentAndDefinition.remove(deploymentId, resourceId > 0 ? resourceId : key);
      if (wasTemplate) {
        stats.addDelta(
            BUSINESS_RAFT_GLOBAL_SHARD,
            BusinessStatsDomain.TEMPLATE,
            MutableBusinessStatsRepository.SUB_TOTAL,
            -1L);
      }
    }
  }

  @Override
  public ResourceDefinitionRecord get(final long key) {
    resourceDefinitionIdDbKey.wrapLong(key);
    if (deploymentAndDefinitionFamily.get(resourceDefinitionIdDbKey) != null) {
      entityDbValue.unwrap(recordBuffer);
      return recordBuffer;
    }
    return null;
  }

  @Override
  public void get(final long key, final DeploymentRecord record) {
    resourceDefinitionIdDbKey.wrapLong(key);
    if (deploymentAndDefinitionFamily.get(resourceDefinitionIdDbKey) != null) {
      entityDbValue.unwrap(record.resourceDefinitions().add());
    }
  }

  @Override
  public TemplateListPage listTemplates(
      final String tenantId, final long afterResourceDefinitionId, final int limit) {
    final List<TemplateRow> rows = new ArrayList<>(limit + 1);
    // 收满页后再命中一条即停（证明还有下一页）
    final var collect = new ArrayList<TemplateRow>(limit + 1);
    if (afterResourceDefinitionId > 0) {
      final LongType startKey = new LongType();
      startKey.wrapLong(afterResourceDefinitionId);
      deploymentAndDefinitionFamily.whileTrueReverse(
          startKey,
          (key, entity) ->
              collectTemplate(
                  key.getValue(), entity, tenantId, afterResourceDefinitionId, limit, collect));
    } else {
      deploymentAndDefinitionFamily.whileTrueReverse(
          (key, entity) -> collectTemplate(key.getValue(), entity, tenantId, 0L, limit, collect));
    }
    rows.addAll(collect);
    return rows.size() <= limit
        ? new TemplateListPage(List.copyOf(rows), null)
        : new TemplateListPage(
            List.copyOf(rows.subList(0, limit)), rows.get(limit - 1).resourceDefinitionId());
  }

  private boolean collectTemplate(
      final long id,
      final ResourceDefinitionEntity entity,
      final String tenantId,
      final long afterResourceDefinitionId,
      final int limit,
      final List<TemplateRow> out) {
    // 行投影在回调内完成（entity 是复用缓冲，跨迭代步覆写）
    if (id == afterResourceDefinitionId) {
      return true;
    }
    if (entity.getResourceType() != ResourceType.TEMPLATE) {
      return true;
    }
    final String rowTenant = entity.getTenantId();
    if (tenantId != null && !tenantId.isEmpty() && !tenantId.equals(rowTenant)) {
      return true;
    }
    out.add(toTemplateRow(id, entity));
    return out.size() <= limit;
  }

  @Override
  public TemplateRow getTemplate(final long resourceDefinitionId) {
    resourceDefinitionIdDbKey.wrapLong(resourceDefinitionId);
    if (deploymentAndDefinitionFamily.get(resourceDefinitionIdDbKey) == null
        || entityDbValue.getResourceType() != ResourceType.TEMPLATE) {
      return null;
    }
    return toTemplateRow(resourceDefinitionId, entityDbValue);
  }

  private TemplateRow toTemplateRow(final long id, final ResourceDefinitionEntity entity) {
    final Map<String, String> extendedData =
        entity.getExtendedData().entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry -> String.valueOf(entry.getValue()),
                    (left, right) -> left));
    return new TemplateRow(
        id,
        entity.getDeploymentId(),
        entity.getResourceDefinitionName(),
        entity.getDefinitionVersion(),
        entity.getTenantId(),
        new String(entity.getResource(), StandardCharsets.UTF_8),
        extendedData);
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {}
}
