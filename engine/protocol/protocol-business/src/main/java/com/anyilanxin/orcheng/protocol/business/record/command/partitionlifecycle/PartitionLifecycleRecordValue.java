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

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import java.util.List;

/**
 * 分区生命周期独立命令域精简 Record 契约（5 字段）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface PartitionLifecycleRecordValue extends RecordValue {
  /** 单分区目标 id（{@code SCALE_UP / SYNC_CHECK / SYNC_READY / REMOVE}） */
  int getPartitionId();

  /** 批量分区 id 升序列表（{@code REGISTER}） */
  List<Integer> getPartitionIds();

  /** 分区已应用的全局分发水位（{@code S_snap / localWm / readyDistSeq}） */
  long getLastAppliedDistSeq();

  /** {@code REGISTER} 语义开关：{@code true} 为扩容引导前预登记（存在即记账+钉 GC+等待转正）；{@code false} 为初始化/对账正式登记。 */
  boolean isScaleUpPreRegister();

  /** 生命周期状态（用于事件观测） */
  PartitionLifecycleLifeCycle getLifeCycle();
}
