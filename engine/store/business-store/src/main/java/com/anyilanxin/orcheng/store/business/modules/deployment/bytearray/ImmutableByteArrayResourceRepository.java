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

import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.store.business.ShardDataSplit;
import java.util.List;
import java.util.Map;

/**
 * 字节资源域只读仓储接口。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableByteArrayResourceRepository extends ShardDataSplit {
  ResourceDefinitionRecord get(long key);

  void get(long key, DeploymentRecord record);

  /**
   * 分页列出已部署的模版资源（.template），按资源定义 id 倒序（最新部署在前）。
   *
   * @param tenantId 可选租户过滤，空表示不过滤
   * @param afterResourceDefinitionId 上一页末行资源定义 id，0 表示首页
   * @param limit 页大小（调用方已归一）
   * @return 当页行与下一页游标（无下一页时 nextCursor 为 null）
   */
  TemplateListPage listTemplates(String tenantId, long afterResourceDefinitionId, int limit);

  /**
   * 按资源定义 id 取单个已部署模版资源。
   *
   * @param resourceDefinitionId 资源定义 id
   * @return 模版行；id 不存在或该资源不是模版时为 null
   */
  TemplateRow getTemplate(long resourceDefinitionId);

  record TemplateListPage(List<TemplateRow> rows, Long nextCursor) {}

  record TemplateRow(
      long resourceDefinitionId,
      long deploymentId,
      String resourceName,
      int version,
      String tenantId,
      String content,
      Map<String, String> extendedData) {}
}
