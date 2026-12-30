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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_116;
import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_117;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_282;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.CommandApiValueLifeCycle;

/**
 * 决策评估 API 生命周期：评估请求 / 评估响应。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum CommandApiDecisionValueLifeCycle implements CommandApiValueLifeCycle {
  EVALUATE_REQUEST((short) 0, PROCESS_INDEX_282, RECORD_INDEX_116),
  EVALUATE_RESPONSE((short) 1, NOT_PROCESS_INDEX, RECORD_INDEX_117);

  private final short value;
  private final short processIndex;
  private final short recordIndex;

  CommandApiDecisionValueLifeCycle(
      final short value, final short processIndex, final short recordIndex) {
    this.value = value;
    this.processIndex = processIndex;
    this.recordIndex = recordIndex;
  }

  public short getValueState() {
    return value;
  }

  public static CommandApiValueLifeCycle from(final short value) {
    return switch (value) {
      case 0 -> EVALUATE_REQUEST;
      case 1 -> EVALUATE_RESPONSE;
      default -> throw new IllegalStateException("Unexpected value: " + value);
    };
  }

  @Override
  public short value() {
    return value;
  }

  @Override
  public short processIndex() {
    return processIndex;
  }

  @Override
  public ValueType getValueType() {
    return ValueType.DECISION_EVALUATION_API;
  }

  @Override
  public short recordIndex() {
    return recordIndex;
  }
}
