/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.engine.query.business.template;

import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.store.business.BusinessRepository;

/**
 * 已部署模版详情查询处理器（任意分区可执行——字节资源随部署分发落全分区本地库）： 按资源定义 id 单查，返回 .template 资源的 UTF-8
 * 内容与扩展元数据，供控制台模版预览页直达/刷新。
 */
public final class TemplateDetailProcessor implements QueryProcessor<TemplateDetailQueryVo> {

  @Override
  public String type() {
    return QueryTypes.TEMPLATE_DETAIL;
  }

  @Override
  public Class<TemplateDetailQueryVo> requestType() {
    return TemplateDetailQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final TemplateDetailQueryVo query) {
    final var row =
        repository.byteArrayResourceRepository().getTemplate(query.resourceDefinitionId());
    if (row == null) {
      throw new IllegalStateException("模版不存在: " + query.resourceDefinitionId());
    }
    return new TemplateListVo.Row(
        row.resourceDefinitionId(),
        row.deploymentId(),
        row.resourceName(),
        row.version(),
        row.tenantId(),
        row.content(),
        row.extendedData());
  }
}
