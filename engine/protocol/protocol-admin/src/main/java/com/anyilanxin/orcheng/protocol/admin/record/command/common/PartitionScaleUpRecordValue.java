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
 * 扩容新分区生命周期追平命令记录契约（发往业务分区 1 Leader）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface PartitionScaleUpRecordValue extends PartitionExecutionRecordValue {
  /** 分区组 */
  String getPartitionGroup();

  /** 目标执行分区 id（固定为业务分区 1） */
  int getPartitionId();

  /** 刚扩容创建完成的新分区 id */
  int getScaledUpPartitionId();
}
