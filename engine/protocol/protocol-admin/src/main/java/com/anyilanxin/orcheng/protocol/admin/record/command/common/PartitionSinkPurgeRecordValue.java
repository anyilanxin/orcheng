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
package com.anyilanxin.orcheng.protocol.admin.record.command.common;

import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionRecordValue;

/**
 * 分区外部 Sink 数据清空命令记录契约（下发给目标分区 Leader，触发全部 Sink 的分区级 {@code purge}）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface PartitionSinkPurgeRecordValue extends PartitionExecutionRecordValue {
  /** 分区组 */
  String getPartitionGroup();

  /** 分区 id */
  int getPartitionId();
}
