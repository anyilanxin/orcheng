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

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.List;

/**
 * 已部署模版列表查询处理器（任意分区可执行——字节资源随部署分发落全分区本地库）： 资源定义 id 倒序游标续扫，返回 .template 资源的 UTF-8 内容与扩展元数据。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class TemplateListProcessor implements QueryProcessor<TemplateListQueryVo> {

  @Override
  public String type() {
    return QueryTypes.TEMPLATE_LIST;
  }

  @Override
  public Class<TemplateListQueryVo> requestType() {
    return TemplateListQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final TemplateListQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final var page =
        repository
            .byteArrayResourceRepository()
            .listTemplates(query.tenantId(), query.afterResourceDefinitionId(), limit);
    final List<TemplateListVo.Row> rows =
        page.rows().stream()
            .map(
                row ->
                    new TemplateListVo.Row(
                        row.resourceDefinitionId(),
                        row.deploymentId(),
                        row.resourceName(),
                        row.version(),
                        row.tenantId(),
                        row.content(),
                        row.extendedData()))
            .toList();
    return new TemplateListVo(rows, page.nextCursor());
  }
}
