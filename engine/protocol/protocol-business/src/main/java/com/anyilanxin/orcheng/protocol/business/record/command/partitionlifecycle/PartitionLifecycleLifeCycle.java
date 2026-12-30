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
package com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_107;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.NOT_PROCESS_INDEX;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_258;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_259;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_260;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_261;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_262;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_263;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_264;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.PROCESS_INDEX_265;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.CommandValueLifeCycle;

/**
 * 分区生命周期独立命令域状态枚举（复用原挂在并行分发上的连续槽位 {@code PROCESS_INDEX_258..265}）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public enum PartitionLifecycleLifeCycle implements CommandValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),

  PARTITION_SCALE_UP((short) 0, PROCESS_INDEX_258),

  PARTITION_SCALED_UP((short) 1, PROCESS_INDEX_259),

  PARTITION_SYNC_CHECK((short) 2, PROCESS_INDEX_260),

  PARTITION_SYNC_READY((short) 3, PROCESS_INDEX_261),

  PARTITION_REMOVE((short) 4, PROCESS_INDEX_262),

  PARTITION_REMOVED((short) 5, PROCESS_INDEX_263),

  PARTITION_REGISTER((short) 6, PROCESS_INDEX_264),

  PARTITION_REGISTERED((short) 7, PROCESS_INDEX_265);

  private final short value;
  private final short processIndex;

  PartitionLifecycleLifeCycle(final short value, final short processIndex) {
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
  public ValueType getValueType() {
    return ValueType.PARTITION_LIFECYCLE;
  }

  @Override
  public short recordIndex() {
    return RECORD_INDEX_107;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 0 -> PARTITION_SCALE_UP;
      case 1 -> PARTITION_SCALED_UP;
      case 2 -> PARTITION_SYNC_CHECK;
      case 3 -> PARTITION_SYNC_READY;
      case 4 -> PARTITION_REMOVE;
      case 5 -> PARTITION_REMOVED;
      case 6 -> PARTITION_REGISTER;
      case 7 -> PARTITION_REGISTERED;
      default -> UNKNOWN;
    };
  }

  public static PartitionLifecycleLifeCycle fromValue(final short value) {
    return switch (value) {
      case 0 -> PARTITION_SCALE_UP;
      case 1 -> PARTITION_SCALED_UP;
      case 2 -> PARTITION_SYNC_CHECK;
      case 3 -> PARTITION_SYNC_READY;
      case 4 -> PARTITION_REMOVE;
      case 5 -> PARTITION_REMOVED;
      case 6 -> PARTITION_REGISTER;
      case 7 -> PARTITION_REGISTERED;
      default -> NULL_VAL;
    };
  }
}
