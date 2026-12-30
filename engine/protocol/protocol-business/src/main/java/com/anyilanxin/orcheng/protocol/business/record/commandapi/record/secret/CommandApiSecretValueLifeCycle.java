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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret;

import static com.anyilanxin.orcheng.protocol.business.RecordMappingIndex.*;
import static com.anyilanxin.orcheng.protocol.business.RecordProcessIndex.*;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.CommandApiValueLifeCycle;

/**
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum CommandApiSecretValueLifeCycle implements CommandApiValueLifeCycle {
  DEPLOY_REQUEST((short) 0, PROCESS_INDEX_245, RECORD_INDEX_99),
  DEPLOY_RESPONSE((short) 1, NOT_PROCESS_INDEX, RECORD_INDEX_100),
  DELETE_REQUEST((short) 2, PROCESS_INDEX_246, RECORD_INDEX_101),
  DELETE_RESPONSE((short) 3, NOT_PROCESS_INDEX, RECORD_INDEX_102);

  private final short value;
  private final short processIndex;
  private final short recordIndex;

  CommandApiSecretValueLifeCycle(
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
      case 0 -> DEPLOY_REQUEST;
      case 1 -> DEPLOY_RESPONSE;
      case 2 -> DELETE_REQUEST;
      case 3 -> DELETE_RESPONSE;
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
    return ValueType.SECRET_API;
  }

  @Override
  public short recordIndex() {
    return recordIndex;
  }
}
