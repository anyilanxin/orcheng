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
package com.anyilanxin.orcheng.protocol.business.record.command.compensation;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_115;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_276;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_277;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_278;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_279;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;

/** BPMN 2.0.2 补偿订阅生命周期枚举。 */
public enum CompensationSubscriptionLifeCycle implements ValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),
  CREATED((short) 1, PROCESS_INDEX_276),
  TRIGGERED((short) 2, PROCESS_INDEX_277),
  COMPLETED((short) 3, PROCESS_INDEX_278),
  CANCELED((short) 4, PROCESS_INDEX_279);

  private final short value;
  private final short processIndex;

  CompensationSubscriptionLifeCycle(final short value, final short processIndex) {
    this.value = value;
    this.processIndex = processIndex;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 1 -> CREATED;
      case 2 -> TRIGGERED;
      case 3 -> COMPLETED;
      case 4 -> CANCELED;
      default -> UNKNOWN;
    };
  }

  public static CompensationSubscriptionLifeCycle fromValue(final short value) {
    return switch (value) {
      case 1 -> CREATED;
      case 2 -> TRIGGERED;
      case 3 -> COMPLETED;
      case 4 -> CANCELED;
      default -> NULL_VAL;
    };
  }

  @Override
  public ValueType getValueType() {
    return ValueType.COMPENSATION_SUBSCRIPTION;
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
  public short recordIndex() {
    return RECORD_INDEX_115;
  }
}
