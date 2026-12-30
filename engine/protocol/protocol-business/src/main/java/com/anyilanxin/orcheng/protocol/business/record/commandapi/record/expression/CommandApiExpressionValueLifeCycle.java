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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.expression;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_85;
import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_86;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_227;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.CommandApiValueLifeCycle;

/**
 * 表达式评估 API 生命周期：评估请求 / 评估结果。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum CommandApiExpressionValueLifeCycle implements CommandApiValueLifeCycle {
  EVALUATE_REQUEST((short) 0, PROCESS_INDEX_227, RECORD_INDEX_85),
  EVALUATE_RESPONSE((short) 1, NOT_PROCESS_INDEX, RECORD_INDEX_86);

  private final short value;
  private final short processIndex;
  private final short recordIndex;

  CommandApiExpressionValueLifeCycle(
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
    return ValueType.EXPRESSION_API;
  }

  @Override
  public short recordIndex() {
    return recordIndex;
  }
}
