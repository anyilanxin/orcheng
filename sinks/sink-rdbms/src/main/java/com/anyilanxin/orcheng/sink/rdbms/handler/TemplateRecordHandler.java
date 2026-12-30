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
package com.anyilanxin.orcheng.sink.rdbms.handler;

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.TEMPLATE;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionValue;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceType;
import com.anyilanxin.orcheng.sink.rdbms.model.TemplateDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.JsonValues;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/**
 * 连接器模版（{@code .template} 统一资源部署）：只在 {@code CREATED} 时保存一行，删除事件被忽略以保留历史。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class TemplateRecordHandler implements RecordModelHandler {

  @Override
  public ValueType valueType() {
    return ValueType.RESOURCE_DEFINITION;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return lifecycle == ResourceDefinitionLifeCycle.CREATED;
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final ResourceDefinitionValue value = (ResourceDefinitionValue) record.getValue();
    if (value.getResourceType() != ResourceType.TEMPLATE) {
      return;
    }
    final var model = new TemplateDbModel();
    model.setResourceDefinitionId(value.getResourceDefinitionId());
    model.setDeploymentId(value.getDeploymentId());
    model.setResourceName(value.getResourceDefinitionName());
    model.setVersion(value.getDefinitionVersion());
    model.setTenantId(value.getTenantId());
    model.setChecksum(
        value.getChecksum() == null ? null : HexFormat.of().formatHex(value.getChecksum()));
    model.setTemplateContent(
        value.getResource() == null
            ? null
            : new String(value.getResource(), StandardCharsets.UTF_8));
    model.setExtendedData(JsonValues.toJson(value.getExtendedData()));
    model.setShardId(record.getShardId());
    buffer.offer(RowChange.insert(TEMPLATE, List.of(value.getResourceDefinitionId()), model));
  }
}
