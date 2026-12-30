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
package com.anyilanxin.orcheng.sink.rdbms.write;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.RecordType;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionValue;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceType;
import com.anyilanxin.orcheng.sink.rdbms.handler.TemplateRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.model.TemplateDbModel;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TemplateRecordHandlerTest {

  private final TemplateRecordHandler handler = new TemplateRecordHandler();

  @Test
  void shouldInsertTemplateResourceOnCreated() {
    final var value = new TestResourceValue(ResourceType.TEMPLATE);
    final var buffer = new ChangeBuffer();
    handler.transition(new TestRecord(value), buffer);
    assertThat(buffer.size()).isEqualTo(1);
    final var change = buffer.view().iterator().next();
    assertThat(change.table().name()).isEqualTo("template");
    final var model = (TemplateDbModel) change.model();
    assertThat(model.getResourceDefinitionId()).isEqualTo(88L);
    assertThat(model.getResourceName()).isEqualTo("http-connector.template");
    assertThat(model.getTemplateContent()).isEqualTo("{\"id\":\"http-connector\"}");
    assertThat(model.getShardId()).isEqualTo(1);
  }

  @Test
  void shouldIgnoreNonTemplateResource() {
    final var buffer = new ChangeBuffer();
    handler.transition(
        new TestRecord(new TestResourceValue(ResourceType.BPMN)), buffer);
    assertThat(buffer.isEmpty()).isTrue();
  }

  @Test
  void shouldIgnoreDeleteLifecycle() {
    assertThat(handler.accepts(ResourceDefinitionLifeCycle.DELETED)).isFalse();
    assertThat(handler.accepts(ResourceDefinitionLifeCycle.CREATED_DISTRIBUTE)).isFalse();
  }

  private static final class TestResourceValue implements ResourceDefinitionValue {
    private final ResourceType resourceType;

    TestResourceValue(final ResourceType resourceType) {
      this.resourceType = resourceType;
    }

    @Override
    public long getResourceDefinitionId() {
      return 88L;
    }

    @Override
    public String getResourceDefinitionName() {
      return "http-connector.template";
    }

    @Override
    public int getDefinitionVersion() {
      return 1;
    }

    @Override
    public ResourceType getResourceType() {
      return resourceType;
    }

    @Override
    public byte[] getResource() {
      return "{\"id\":\"http-connector\"}".getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] getChecksum() {
      return new byte[] {1, 2, 3};
    }

    @Override
    public long getDeploymentId() {
      return 77L;
    }

    @Override
    public Map<String, Object> getExtendedData() {
      return Map.of("systemCode", "BASE_SYSTEM");
    }

    @Override
    public String getTenantId() {
      return "<default>";
    }
  }

  private record TestRecord(ResourceDefinitionValue value) implements BusinessEventRecord<ResourceDefinitionValue> {
    @Override
    public long getPosition() {
      return 1L;
    }

    @Override
    public long getKey() {
      return 88L;
    }

    @Override
    public long getTimestamp() {
      return 0L;
    }

    @Override
    public int getShardId() {
      return 1;
    }

    @Override
    public ValueType getValueType() {
      return ValueType.RESOURCE_DEFINITION;
    }

    @Override
    public ValueLifeCycle getValueState() {
      return ResourceDefinitionLifeCycle.CREATED;
    }

    @Override
    public ResourceDefinitionValue getValue() {
      return value;
    }

    @Override
    public long getSourceRecordPosition() {
      return -1L;
    }

    @Override
    public RecordType getRecordType() {
      return RecordType.EVENT;
    }

    @Override
    public String getRejectionType() {
      return null;
    }

    @Override
    public String getRejectionReason() {
      return null;
    }

    @Override
    public String getAuthorizationMetadata() {
      return "";
    }

    @Override
    public String getBrokerVersion() {
      return "test";
    }

    @Override
    public int getRecordVersion() {
      return 1;
    }
  }
}
