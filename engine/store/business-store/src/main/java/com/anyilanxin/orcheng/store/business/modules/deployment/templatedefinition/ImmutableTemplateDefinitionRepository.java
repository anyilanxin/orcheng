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
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.function.BiFunction;

/**
 * 模板定义域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface ImmutableTemplateDefinitionRepository extends ShardDataSplit {
  TemplateDefinitionRecord get(long key);

  void get(long key, DeploymentRecord record);

  /** 下一个部署版本：按 (key, tenantId) 已有最高版本 +1，未部署过为 1 */
  int getVersion(String templateDefinitionKey, String tenantId);

  void whileRecord(long startAfterId, BiFunction<Long, TemplateDefinitionRecord, Boolean> callback);
}
