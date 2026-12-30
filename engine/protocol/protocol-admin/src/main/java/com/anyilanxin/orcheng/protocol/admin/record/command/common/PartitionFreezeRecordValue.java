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
 * 分区冻结命令记录契约（数据手术前置：关写入入口、停内部触发、两段位点排水）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface PartitionFreezeRecordValue extends PartitionExecutionRecordValue {
  /** 分区组 */
  String getPartitionGroup();

  /** 分区 id */
  int getPartitionId();

  /** 是否等待 sink 排干：销毁侧 true（引擎+sink 两段排水），存活侧 false（仅引擎静止） */
  boolean isDrain();
}
