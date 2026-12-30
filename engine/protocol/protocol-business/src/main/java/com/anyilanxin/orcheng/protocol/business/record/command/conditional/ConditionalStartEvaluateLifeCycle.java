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
package com.anyilanxin.orcheng.protocol.business.record.command.conditional;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_112;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_274;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;

/** BPMN 2.0.2 条件开始事件评估命令生命周期枚举。 */
public enum ConditionalStartEvaluateLifeCycle implements ValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),
  EVALUATE((short) 1, PROCESS_INDEX_274);

  private final short value;
  private final short processIndex;

  ConditionalStartEvaluateLifeCycle(final short value, final short processIndex) {
    this.value = value;
    this.processIndex = processIndex;
  }

  public static ValueLifeCycle from(final short value) {
    return value == 1 ? EVALUATE : UNKNOWN;
  }

  public static ConditionalStartEvaluateLifeCycle fromValue(final short value) {
    return value == 1 ? EVALUATE : NULL_VAL;
  }

  @Override
  public ValueType getValueType() {
    return ValueType.CONDITIONAL_START_EVALUATE;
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
    return RECORD_INDEX_112;
  }
}
