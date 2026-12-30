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
import java.util.List;

/**
 * 业务分区受管台账登记命令记录契约（发往 1 分区 Leader）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface PartitionRegisterRecordValue extends PartitionExecutionRecordValue {
  /** 分区组 */
  String getPartitionGroup();

  /** 目标执行分区 id（固定为 1 分区） */
  int getPartitionId();

  /** 要登记的非 1 业务分区 id 升序列表 */
  List<Integer> getRegisteredPartitionIds();

  /** {@code true} 表示扩容引导前预登记（存在即记账+钉 GC+等待转正，不补插旧历史）；{@code false} 表示初始化/对账正式登记。 */
  default boolean isScaleUpPreRegister() {
    return false;
  }
}
