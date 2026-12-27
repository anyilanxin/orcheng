/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.protocol.business.record.command.distribute.parallel;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_23;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.*;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.CommandValueLifeCycle;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum DistributeParallelLifeCycle implements CommandValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),

  CREATE_DISTRIBUTE((short) 0, PROCESS_INDEX_67),

  CREATE_DISTRIBUTED((short) 1, PROCESS_INDEX_68),

  DISTRIBUTE_START((short) 2, PROCESS_INDEX_69),

  DISTRIBUTE_CONTINUED((short) 3, PROCESS_INDEX_70),

  DISTRIBUTE_ACK((short) 4, PROCESS_INDEX_71),

  DISTRIBUTE_ACKED((short) 5, PROCESS_INDEX_72),

  DISTRIBUTE_AFTER_START((short) 6, PROCESS_INDEX_73),

  DISTRIBUTE_AFTER_STARTED((short) 7, PROCESS_INDEX_74),

  DISTRIBUTE_AFTER_ACK((short) 8, PROCESS_INDEX_75),

  DISTRIBUTE_COMPLETE((short) 9, PROCESS_INDEX_76),

  DISTRIBUTE_COMPLETED((short) 10, PROCESS_INDEX_77),

  DISTRIBUTE_APPLY((short) 11, PROCESS_INDEX_256),

  WATERMARK_ADVANCED((short) 12, PROCESS_INDEX_257),

  PARTITION_SCALE_UP((short) 13, PROCESS_INDEX_258),

  PARTITION_SCALED_UP((short) 14, PROCESS_INDEX_259),

  PARTITION_SYNC_CHECK((short) 15, PROCESS_INDEX_260),

  PARTITION_SYNC_READY((short) 16, PROCESS_INDEX_261),

  PARTITION_REMOVE((short) 17, PROCESS_INDEX_262),

  PARTITION_REMOVED((short) 18, PROCESS_INDEX_263),

  PARTITION_REGISTER((short) 19, PROCESS_INDEX_264),

  PARTITION_REGISTERED((short) 20, PROCESS_INDEX_265);

  private final short value;
  private final short processIndex;

  DistributeParallelLifeCycle(final short value, final short processIndex) {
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
    return ValueType.DISTRIBUTE_PARALLEL;
  }

  @Override
  public short recordIndex() {
    return RECORD_INDEX_23;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 0 -> CREATE_DISTRIBUTE;
      case 1 -> CREATE_DISTRIBUTED;
      case 2 -> DISTRIBUTE_START;
      case 3 -> DISTRIBUTE_CONTINUED;
      case 4 -> DISTRIBUTE_ACK;
      case 5 -> DISTRIBUTE_ACKED;
      case 6 -> DISTRIBUTE_AFTER_START;
      case 7 -> DISTRIBUTE_AFTER_STARTED;
      case 8 -> DISTRIBUTE_AFTER_ACK;
      case 9 -> DISTRIBUTE_COMPLETE;
      case 10 -> DISTRIBUTE_COMPLETED;
      case 11 -> DISTRIBUTE_APPLY;
      case 12 -> WATERMARK_ADVANCED;
      case 13 -> PARTITION_SCALE_UP;
      case 14 -> PARTITION_SCALED_UP;
      case 15 -> PARTITION_SYNC_CHECK;
      case 16 -> PARTITION_SYNC_READY;
      case 17 -> PARTITION_REMOVE;
      case 18 -> PARTITION_REMOVED;
      case 19 -> PARTITION_REGISTER;
      case 20 -> PARTITION_REGISTERED;
      default -> UNKNOWN;
    };
  }

  public static DistributeParallelLifeCycle fromValue(final short value) {
    return switch (value) {
      case 0 -> CREATE_DISTRIBUTE;
      case 1 -> CREATE_DISTRIBUTED;
      case 2 -> DISTRIBUTE_START;
      case 3 -> DISTRIBUTE_CONTINUED;
      case 4 -> DISTRIBUTE_ACK;
      case 5 -> DISTRIBUTE_ACKED;
      case 6 -> DISTRIBUTE_AFTER_START;
      case 7 -> DISTRIBUTE_AFTER_STARTED;
      case 8 -> DISTRIBUTE_AFTER_ACK;
      case 9 -> DISTRIBUTE_COMPLETE;
      case 10 -> DISTRIBUTE_COMPLETED;
      case 11 -> DISTRIBUTE_APPLY;
      case 12 -> WATERMARK_ADVANCED;
      case 13 -> PARTITION_SCALE_UP;
      case 14 -> PARTITION_SCALED_UP;
      case 15 -> PARTITION_SYNC_CHECK;
      case 16 -> PARTITION_SYNC_READY;
      case 17 -> PARTITION_REMOVE;
      case 18 -> PARTITION_REMOVED;
      case 19 -> PARTITION_REGISTER;
      case 20 -> PARTITION_REGISTERED;
      default -> NULL_VAL;
    };
  }
}
