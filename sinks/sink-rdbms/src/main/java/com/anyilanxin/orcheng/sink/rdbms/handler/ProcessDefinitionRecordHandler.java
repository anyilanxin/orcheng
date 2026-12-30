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

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.PROCESS_DEFINITION;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ProcessDefinitionRecordValue;
import com.anyilanxin.orcheng.sink.rdbms.model.ProcessDefinitionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.JsonValues;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/**
 * 流程定义：CREATED 保存全量行（含资源内容、启动事件与初始状态），ACTIVATED / SUSPENDED / DELETED 投影状态与启动事件变更
 * （保留历史定义行以供运行/历史实例关联查询，R2-P1-60）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ProcessDefinitionRecordHandler implements RecordModelHandler {

  @Override
  public ValueType valueType() {
    return ValueType.PROCESS_DEFINITION;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return lifecycle == ProcessDefinitionLifeCycle.CREATED
        || lifecycle == ProcessDefinitionLifeCycle.ACTIVATED
        || lifecycle == ProcessDefinitionLifeCycle.SUSPENDED
        || lifecycle == ProcessDefinitionLifeCycle.DELETED;
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final ProcessDefinitionRecordValue value = (ProcessDefinitionRecordValue) record.getValue();
    final ValueLifeCycle state = record.getValueState();
    if (state == ProcessDefinitionLifeCycle.CREATED) {
      final var model = new ProcessDefinitionDbModel();
      model.setProcessDefinitionId(value.getProcessDefinitionId());
      model.setDefinitionKey(value.getProcessDefinitionKey());
      model.setDefinitionName(value.getProcessDefinitionName());
      model.setVersion(value.getProcessDefinitionVersion());
      model.setVersionTag(value.getVersionTag());
      model.setHistoryTimeToLive(value.getHistoryTimeToLive());
      model.setDeploymentId(value.getDeploymentId());
      model.setResourceDefinitionId(value.getResourceDefinitionId());
      model.setResourceName(value.getResourceDefinitionName());
      model.setChecksum(
          value.getChecksum() == null ? null : HexFormat.of().formatHex(value.getChecksum()));
      model.setStarterEvents(JsonValues.toJson(value.getStarterEvents()));
      model.setCandidateStarterGroups(JsonValues.toJson(value.getCandidateStarterGroups()));
      model.setCandidateStarterUsers(JsonValues.toJson(value.getCandidateStarterUsers()));
      model.setResourceContent(
          value.getResource() == null
              ? null
              : new String(value.getResource(), StandardCharsets.UTF_8));
      model.setState(value.isSuspension() ? "SUSPENDED" : "ACTIVE");
      model.setExtendedData(JsonValues.toJson(value.getExtendedData()));
      model.setShardId(record.getShardId());
      buffer.offer(
          RowChange.insert(PROCESS_DEFINITION, List.of(value.getProcessDefinitionId()), model));
      return;
    }
    final var model = new ProcessDefinitionDbModel();
    model.setProcessDefinitionId(value.getProcessDefinitionId());
    if (state == ProcessDefinitionLifeCycle.ACTIVATED) {
      model.setState("ACTIVE");
      model.setStarterEvents(JsonValues.toJson(value.getStarterEvents()));
    } else if (state == ProcessDefinitionLifeCycle.SUSPENDED) {
      model.setState("SUSPENDED");
      model.setStarterEvents(JsonValues.toJson(value.getStarterEvents()));
    } else if (state == ProcessDefinitionLifeCycle.DELETED) {
      model.setState("DELETED");
    }
    buffer.offer(
        RowChange.update(PROCESS_DEFINITION, List.of(value.getProcessDefinitionId()), model));
  }
}
