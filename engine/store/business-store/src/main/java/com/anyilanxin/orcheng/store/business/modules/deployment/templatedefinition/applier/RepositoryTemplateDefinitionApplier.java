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
package com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessApplier;

/**
 * 模板定义应用器契约。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface RepositoryTemplateDefinitionApplier<Record extends TemplateDefinitionRecordValue>
    extends BusinessApplier<Record> {

  @Override
  default ValueType valueType() {
    return ValueType.TEMPLATE_DEFINITION;
  }

  @Override
  TemplateDefinitionLifeCycle valueState();
}
