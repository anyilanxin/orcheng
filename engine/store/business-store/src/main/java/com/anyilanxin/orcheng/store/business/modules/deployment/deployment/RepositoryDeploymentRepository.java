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
package com.anyilanxin.orcheng.store.business.modules.deployment.deployment;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.DataSplitRegister;
import com.anyilanxin.orcheng.store.business.core.ColumnFamily;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.TransactionContext;
import com.anyilanxin.orcheng.store.business.core.types.LongType;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.BpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.MutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.ByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.MutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinition;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentEntity;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.MutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.ImmutableTemplateDefinitionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.springframework.beans.factory.BeanFactory;

/**
 * 部署域仓储实现：部署记录的读写。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RepositoryDeploymentRepository implements MutableDeploymentRepository {
  private final LongType deploymentIdDbKey;
  private final ColumnFamily<LongType, DeploymentEntity> deploymentColumnFamily;
  private final DeploymentEntity entityDbValue;
  private final DeploymentRecord recordBuffer;

  private final DeploymentAndDefinitionRepository deploymentAndDefinition;
  private final MutableByteArrayResourceRepository byteArrayResource;
  private final MutableDmnResourceRepository dmnResource;
  private final MutableBpmnResourceRepository bpmnResource;
  private final ImmutableTemplateDefinitionRepository templateDefinition;

  public RepositoryDeploymentRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final BeanFactory beanFactory,
      final MeterRegistry meterRegistry,
      final MutableDmnResourceRepository dmnResource,
      final ImmutableTemplateDefinitionRepository templateDefinition) {
    this(
        db,
        transaction,
        splitRegister,
        new ByteArrayResourceRepository(db, transaction, splitRegister),
        new BpmnResourceRepository(db, transaction, splitRegister, beanFactory, meterRegistry),
        dmnResource,
        templateDefinition);
  }

  public RepositoryDeploymentRepository(
      final KvStore db,
      final TransactionContext transaction,
      final DataSplitRegister splitRegister,
      final MutableByteArrayResourceRepository byteArrayResource,
      final MutableBpmnResourceRepository bpmnResource,
      final MutableDmnResourceRepository dmnResource,
      final ImmutableTemplateDefinitionRepository templateDefinition) {
    this.byteArrayResource = byteArrayResource;
    this.dmnResource = dmnResource;
    this.templateDefinition = templateDefinition;
    this.bpmnResource = bpmnResource;
    deploymentAndDefinition = new DeploymentAndDefinitionRepository(db, transaction, splitRegister);

    deploymentIdDbKey = new LongType();
    entityDbValue = new DeploymentEntity();
    recordBuffer = new DeploymentRecord();
    deploymentColumnFamily =
        db.createColumnFamily(
            BusinessRepositoryColumnFamilies.DEPLOYMENT,
            transaction,
            deploymentIdDbKey,
            entityDbValue);
  }

  @Override
  public void save(final long key, final DeploymentRecord record) {
    deploymentIdDbKey.wrapLong(key);
    entityDbValue.wrap(record);
    deploymentColumnFamily.put(deploymentIdDbKey, entityDbValue);
  }

  @Override
  public void update(final long key, final DeploymentRecord record) {
    save(key, record);
  }

  @Override
  public void delete(final long key) {
    deploymentIdDbKey.wrapLong(key);
    deploymentColumnFamily.delete(deploymentIdDbKey);
  }

  @Override
  public DeploymentRecord get(final long key, final String tenantId) {
    deploymentIdDbKey.wrapLong(key);
    if (deploymentColumnFamily.get(deploymentIdDbKey) == null) {
      return null;
    }
    if (tenantId != null && !tenantId.isEmpty() && !tenantId.equals(entityDbValue.getTenantId())) {
      return null;
    }
    entityDbValue.unwrap(recordBuffer);
    final List<DeploymentAndDefinition> deploymentAndDefinitions = deploymentAndDefinition.get(key);
    for (final DeploymentAndDefinition definition : deploymentAndDefinitions) {
      switch (definition.type()) {
        case DECISION_DEFINITION -> dmnResource.getDecision(definition.relationId(), recordBuffer);
        case DECISION_REQUIREMENT_DEFINITION ->
            dmnResource.getDecisionRequirement(definition.relationId(), recordBuffer);
        case PROCESS_DEFINITION -> bpmnResource.get(definition.relationId(), recordBuffer);
        case RESOURCE_DEFINITION -> byteArrayResource.get(definition.relationId(), recordBuffer);
        case TEMPLATE_DEFINITION -> templateDefinition.get(definition.relationId(), recordBuffer);
      }
    }
    return recordBuffer;
  }

  @Override
  public void splitLocalFamilyData(final int shardId, final DataVisitor visitor) {}
}
