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
package com.anyilanxin.orcheng.protocol.business.record.command.activityinstance;

/**
 * 活动实例的加签状态标记：NONE=无加签；FROZEN=前加签冻结中；AWAITING=后加签待放行。
 *
 * <p>⚠️ wire 契约：EnumProperty 按 ordinal 编解码，枚举常量只能尾部追加。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum AddSignState {
  /** 无加签 */
  NONE,
  /** 前加签冻结中（原任务禁止完成/出边） */
  FROZEN,
  /** 后加签待放行（原任务已完成，活动延迟结束直至加签归零） */
  AWAITING
}
