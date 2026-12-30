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
package com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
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
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.DeploymentAndDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinitionType;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.record.TemplateDefinitionEntity;
import java.util.function.BiFunction;
import org.agrona.DirectBuffer;

/**
 * 模板定义域仓储实现（全局列族，随部署分发落全分区；与 BPMN 流程定义同构）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class TemplateDefinitionRepository implements MutableTemplateDefinitionRepository {
  private static final int LASTER_VERSION = -1;
  private final DeploymentAndDefinitionRepository deploymentAndDefinition;
  private final ByteArrayResourceRepository byteArrayResource;
  private final TemplateDefinitionRecord recordBuffer;
  private final StringType tenantIdDbKey;
  private final StringType templateDefinitionKeyDbKey;
  private final TemplateDefinitionEntity entityDbValue;
  private final LongType templateDefinitionIdDbKey;
  private final ColumnFamily<LongType, TemplateDefinitionEntity> templateDefinitionColumnFamily;
  private final IntType templateDefinitionVersionDbKey;
  private final TenantAwareKeyType<CompositeKeyType<StringType, IntType>>
      templateDefinitionKeyVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<CompositeKeyType<StringType, IntType>>, LongType>
      templateDefinitionVersionColumnFamily;
  private final TenantAwareKeyType<StringType> templateDefinitionKeyLatestVersionDbTenantAwareKey;
  private final ColumnFamily<TenantAwareKeyType<StringType>, IntType>
      templateDefinitionLatestVersionColumnFamily;

  public TemplateDefinitionRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister) {
    byteArrayResource = new ByteArrayResourceRepository(db, transaction, splitRegister);
    deploymentAndDefinition = new DeploymentAndDefinitionRepository(db, transaction, splitRegister);

    recordBuffer = new TemplateDefinitionRecord();
    tenantIdDbKey = new StringType();
    templateDefinitionKeyDbKey = new StringType();
    entityDbValue = new TemplateDefinitionEntity();
    templateDefinitionIdDbKey = new LongType();
    templateDefinitionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TEMPLATE_DEFINITION,
            transaction,
            templateDefinitionIdDbKey,
            entityDbValue);

    templateDefinitionVersionDbKey = new IntType();
    templateDefinitionKeyVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey,
            new CompositeKeyType<>(templateDefinitionKeyDbKey, templateDefinitionVersionDbKey),
            TenantAwareKeyType.PlacementType.PREFIX);
    templateDefinitionVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TEMPLATE_DEFINITION_KEY_VERSION,
            transaction,
            templateDefinitionKeyVersionDbTenantAwareKey,
            templateDefinitionIdDbKey);

    templateDefinitionKeyLatestVersionDbTenantAwareKey =
        new TenantAwareKeyType<>(
            tenantIdDbKey, templateDefinitionKeyDbKey, TenantAwareKeyType.PlacementType.PREFIX);
    templateDefinitionLatestVersionColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.TEMPLATE_DEFINITION_KEY_LASTER_VERSION,
            transaction,
            templateDefinitionKeyLatestVersionDbTenantAwareKey,
            templateDefinitionVersionDbKey);
  }

  @Override
  public void save(final long key, final TemplateDefinitionRecord record) {
    tenantIdDbKey.wrapString(record.getTenantId());
    templateDefinitionKeyDbKey.wrapString(record.getTemplateDefinitionKey());
    templateDefinitionIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    templateDefinitionColumnFamily.put(templateDefinitionIdDbKey, entityDbValue);

    // 最新版本指针
    templateDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
    templateDefinitionVersionColumnFamily.put(
        templateDefinitionKeyVersionDbTenantAwareKey, templateDefinitionIdDbKey);

    // 具体版本索引
    templateDefinitionVersionDbKey.wrapInt(record.getTemplateDefinitionVersion());
    templateDefinitionVersionColumnFamily.put(
        templateDefinitionKeyVersionDbTenantAwareKey, templateDefinitionIdDbKey);

    // 最高版本号
    templateDefinitionLatestVersionColumnFamily.put(
        templateDefinitionKeyLatestVersionDbTenantAwareKey, templateDefinitionVersionDbKey);

    deploymentAndDefinition.add(
        record.getDeploymentId(),
        record.getTemplateDefinitionId(),
        DeploymentAndDefinitionType.TEMPLATE_DEFINITION);
  }

  @Override
  public int getVersion(final String templateDefinitionKey, final String tenantId) {
    tenantIdDbKey.wrapString(tenantId);
    templateDefinitionKeyDbKey.wrapString(templateDefinitionKey);
    if (templateDefinitionLatestVersionColumnFamily.get(
            templateDefinitionKeyLatestVersionDbTenantAwareKey)
        != null) {
      return templateDefinitionVersionDbKey.getValue() + 1;
    }
    return 1;
  }

  @Override
  public TemplateDefinitionRecord get(final long key) {
    templateDefinitionIdDbKey.wrapLong(key);
    if (templateDefinitionColumnFamily.get(templateDefinitionIdDbKey) != null) {
      entityDbValue.unwrap(recordBuffer);
      final ResourceDefinitionRecord resource =
          byteArrayResource.get(recordBuffer.getResourceDefinitionId());
      if (resource != null) {
        final DirectBuffer resourceBuffer = resource.getResourceBuffer();
        recordBuffer.setResource(resourceBuffer, 0, resourceBuffer.capacity());
      }
      return recordBuffer;
    }
    return null;
  }

  @Override
  public void get(final long key, final DeploymentRecord record) {
    templateDefinitionIdDbKey.wrapLong(key);
    if (templateDefinitionColumnFamily.get(templateDefinitionIdDbKey) != null) {
      entityDbValue.unwrap(record.templateDefinitions().add());
    }
  }

  @Override
  public void delete(final long key) {
    templateDefinitionIdDbKey.wrapLong(key);
    if (templateDefinitionColumnFamily.get(templateDefinitionIdDbKey) == null) {
      return;
    }
    entityDbValue.unwrap(recordBuffer);
    tenantIdDbKey.wrapString(recordBuffer.getTenantId());
    templateDefinitionKeyDbKey.wrapString(recordBuffer.getTemplateDefinitionKey());

    templateDefinitionVersionDbKey.wrapInt(recordBuffer.getTemplateDefinitionVersion());
    templateDefinitionVersionColumnFamily.delete(templateDefinitionKeyVersionDbTenantAwareKey);
    templateDefinitionColumnFamily.delete(templateDefinitionIdDbKey);
    deploymentAndDefinition.remove(
        recordBuffer.getDeploymentId(), recordBuffer.getTemplateDefinitionId());

    // 若删的是当前最新版本，回退最新版本指针并刷新最高版本号
    templateDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
    final LongType latestId =
        templateDefinitionVersionColumnFamily.get(templateDefinitionKeyVersionDbTenantAwareKey);
    if (latestId != null && latestId.getValue() == key) {
      templateDefinitionVersionColumnFamily.delete(templateDefinitionKeyVersionDbTenantAwareKey);
      final long[] maxRemaining = {-1};
      final int[] maxVersion = {-1};
      templateDefinitionVersionColumnFamily.whileEqualPrefix(
          new CompositeKeyType<>(tenantIdDbKey, templateDefinitionKeyDbKey),
          (compositeKey, id) -> {
            final int version = compositeKey.wrappedKey().getSecond().getValue();
            if (version > maxVersion[0]) {
              maxVersion[0] = version;
              maxRemaining[0] = id.getValue();
            }
          });
      if (maxRemaining[0] != -1) {
        templateDefinitionVersionDbKey.wrapInt(maxVersion[0]);
        templateDefinitionLatestVersionColumnFamily.put(
            templateDefinitionKeyLatestVersionDbTenantAwareKey, templateDefinitionVersionDbKey);
        templateDefinitionIdDbKey.wrapLong(maxRemaining[0]);
        templateDefinitionVersionDbKey.wrapInt(LASTER_VERSION);
        templateDefinitionVersionColumnFamily.put(
            templateDefinitionKeyVersionDbTenantAwareKey, templateDefinitionIdDbKey);
      } else {
        templateDefinitionLatestVersionColumnFamily.delete(
            templateDefinitionKeyLatestVersionDbTenantAwareKey);
      }
    }
  }

  @Override
  public void whileRecord(
      final long startAfterId, final BiFunction<Long, TemplateDefinitionRecord, Boolean> callback) {
    if (startAfterId > 0) {
      templateDefinitionIdDbKey.wrapLong(startAfterId + 1);
      templateDefinitionColumnFamily.whileTrue(
          templateDefinitionIdDbKey,
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    } else {
      templateDefinitionColumnFamily.whileTrue(
          (key, value) -> callback.apply(key.getValue(), value.unwrap(recordBuffer)));
    }
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {}
}
