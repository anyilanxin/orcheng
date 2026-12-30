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
package com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.MutableTemplateDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier.RepositoryTemplateDefinitionApplier;

/**
 * 模板定义分发创建事件应用器（目标分区本地落库，与 BPMN 分发链同构）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class RocksdbRepositoryFromDistributeCreateTemplateDefinitionApplierImpl
    implements RepositoryTemplateDefinitionApplier<TemplateDefinitionRecord> {
  private final MutableTemplateDefinitionRepository templateDefinitionRepository;

  public RocksdbRepositoryFromDistributeCreateTemplateDefinitionApplierImpl(
      final BusinessRepository repository) {
    templateDefinitionRepository = repository.templateDefinitionRepository();
  }

  @Override
  public void applyState(final long key, final TemplateDefinitionRecord recordValue) {
    templateDefinitionRepository.save(key, recordValue);
  }

  @Override
  public TemplateDefinitionLifeCycle valueState() {
    return TemplateDefinitionLifeCycle.CREATED_DISTRIBUTE;
  }
}
