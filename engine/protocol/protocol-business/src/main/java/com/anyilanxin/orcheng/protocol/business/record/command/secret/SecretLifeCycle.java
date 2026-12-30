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
package com.anyilanxin.orcheng.protocol.business.record.command.secret;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.RECORD_INDEX_103;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.*;

import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;

/**
 * 密钥域生命周期：部署/删除命令与事件，分发态为分发载荷到达目标分区的命令形态。
 *
 * <p>密钥是部署族资源：部署命令钉 DISTRIBUTE_PARTITION 落源分区，经 DistributeParallel 扇出 全分区；各分区应用按"入 id &gt; 存 id
 * 才落"收敛（全局键单写者保证 id 单调）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum SecretLifeCycle implements ValueLifeCycle {
  NULL_VAL((short) -1, NOT_PROCESS_INDEX),

  DEPLOY((short) 0, PROCESS_INDEX_247),

  DEPLOYED((short) 1, PROCESS_INDEX_248),

  DEPLOY_DISTRIBUTE((short) 2, PROCESS_INDEX_249),

  DELETE((short) 3, PROCESS_INDEX_250),

  DELETED((short) 4, PROCESS_INDEX_251),

  DELETE_DISTRIBUTE((short) 5, PROCESS_INDEX_252);

  private final short value;
  private final short processIndex;

  SecretLifeCycle(final short value, final short processIndex) {
    this.value = value;
    this.processIndex = processIndex;
  }

  public short getValueState() {
    return value;
  }

  public static ValueLifeCycle from(final short value) {
    return switch (value) {
      case 0 -> DEPLOY;
      case 1 -> DEPLOYED;
      case 2 -> DEPLOY_DISTRIBUTE;
      case 3 -> DELETE;
      case 4 -> DELETED;
      case 5 -> DELETE_DISTRIBUTE;
      default -> UNKNOWN;
    };
  }

  @Override
  public short value() {
    return value;
  }

  @Override
  public boolean isEvent() {
    return this == DEPLOYED || this == DELETED;
  }

  @Override
  public short processIndex() {
    return processIndex;
  }

  @Override
  public ValueType getValueType() {
    return ValueType.SECRET;
  }

  @Override
  public short recordIndex() {
    return RECORD_INDEX_103;
  }
}
