/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.engine.query.business.template;

import com.anyilanxin.orcheng.engine.query.PagedResult;
import java.util.List;
import java.util.Map;

/**
 * 已部署模版列表分页查询响应（含模版 JSON 内容，供 BPMN 建模器加载连接器模版）。
 *
 * @param rows 当页行
 * @param nextCursor 末行资源定义 id，还有下一页时非空，否则 null
 * @author zxuanhong
 * @since 2026.12.1
 */
public record TemplateListVo(List<Row> rows, Long nextCursor) implements PagedResult {

  @Override
  public boolean isEmpty() {
    return rows == null || rows.isEmpty();
  }

  /**
   * 已部署模版行。
   *
   * @param resourceDefinitionId 资源定义 id（分页游标载体）
   * @param deploymentId 部署 id
   * @param resourceName 资源名（含 .template 后缀）
   * @param version 资源定义版本
   * @param tenantId 租户
   * @param content 模版 JSON 内容（UTF-8）
   * @param extendedData 部署扩展元数据
   */
  public record Row(
      long resourceDefinitionId,
      long deploymentId,
      String resourceName,
      int version,
      String tenantId,
      String content,
      Map<String, String> extendedData) {}
}
