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
package com.anyilanxin.orcheng.protocol.business.record.command.decision;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_118;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_283;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_284;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.CommandValueLifeCycle;

/**
 * 决策评估审计事件生命周期（纯 EVENT，不落 RocksDB 状态）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum DecisionEvaluationLifeCycle implements CommandValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),
  EVALUATED((short) 1, PROCESS_INDEX_283),
  FAILED((short) 2, PROCESS_INDEX_284);

  private final short value;
  private final short processIndex;

  DecisionEvaluationLifeCycle(final short value, final short processIndex) {
    this.value = value;
    this.processIndex = processIndex;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 1 -> EVALUATED;
      case 2 -> FAILED;
      default -> UNKNOWN;
    };
  }

  @Override
  public short value() {
    return value;
  }

  @Override
  public boolean isEvent() {
    return this != NULL_VAL;
  }

  @Override
  public short processIndex() {
    return processIndex;
  }

  @Override
  public ValueType getValueType() {
    return ValueType.DECISION_EVALUATION;
  }

  @Override
  public short recordIndex() {
    return RECORD_INDEX_118;
  }
}
