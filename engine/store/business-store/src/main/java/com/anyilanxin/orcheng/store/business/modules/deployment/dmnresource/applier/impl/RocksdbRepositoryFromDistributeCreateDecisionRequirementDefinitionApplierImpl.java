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
package com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.MutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.RepositoryDecisionRequirementDefinitionApplier;

/** 决策需求定义分发创建事件应用器。 */
public class RocksdbRepositoryFromDistributeCreateDecisionRequirementDefinitionApplierImpl
    implements RepositoryDecisionRequirementDefinitionApplier<DecisionRequirementDefinitionRecord> {
  private final MutableDmnResourceRepository dmnResource;

  public RocksdbRepositoryFromDistributeCreateDecisionRequirementDefinitionApplierImpl(
      final BusinessRepository repository) {
    this.dmnResource = repository.dmnResourceRepository();
  }

  @Override
  public void applyState(final long key, final DecisionRequirementDefinitionRecord recordValue) {
    dmnResource.saveDecisionRequirement(key, recordValue);
  }

  @Override
  public DecisionRequirementDefinitionLifeCycle valueState() {
    return DecisionRequirementDefinitionLifeCycle.CREATED_DISTRIBUTE;
  }
}
