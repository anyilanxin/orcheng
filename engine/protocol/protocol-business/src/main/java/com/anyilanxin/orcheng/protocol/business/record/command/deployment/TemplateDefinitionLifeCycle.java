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
package com.anyilanxin.orcheng.protocol.business.record.command.deployment;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_104;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_253;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_254;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_286;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_287;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.CommandValueLifeCycle;

/**
 * 模板定义生命周期（与决策定义同构：创建 + 全分区分发落库）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum TemplateDefinitionLifeCycle implements CommandValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),
  CREATED((short) 0, PROCESS_INDEX_253),
  CREATED_DISTRIBUTE((short) 1, PROCESS_INDEX_254),
  DELETED((short) 2, PROCESS_INDEX_286),
  DELETED_DISTRIBUTE((short) 3, PROCESS_INDEX_287);

  private final short value;
  private final short processIndex;

  TemplateDefinitionLifeCycle(final short value, final short processIndex) {
    this.value = value;
    this.processIndex = processIndex;
  }

  @Override
  public short value() {
    return value;
  }

  @Override
  public boolean isEvent() {
    return false;
  }

  @Override
  public short processIndex() {
    return processIndex;
  }

  @Override
  public short recordIndex() {
    return RECORD_INDEX_104;
  }

  @Override
  public ValueType getValueType() {
    return ValueType.TEMPLATE_DEFINITION;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 0 -> CREATED;
      case 1 -> CREATED_DISTRIBUTE;
      case 2 -> DELETED;
      case 3 -> DELETED_DISTRIBUTE;
      default -> UNKNOWN;
    };
  }

  public static TemplateDefinitionLifeCycle fromValue(final short value) {
    return switch (value) {
      case 0 -> CREATED;
      case 1 -> CREATED_DISTRIBUTE;
      case 2 -> DELETED;
      case 3 -> DELETED_DISTRIBUTE;
      default -> NULL_VAL;
    };
  }
}
