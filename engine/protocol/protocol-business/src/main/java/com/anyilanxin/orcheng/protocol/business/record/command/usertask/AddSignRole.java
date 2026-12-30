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
package com.anyilanxin.orcheng.protocol.business.record.command.usertask;

/**
 * 加签角色：标记用户任务是否为加签产生的附加审批任务。
 *
 * <p>⚠️ wire 契约：EnumProperty 按 ordinal 编解码，枚举常量只能尾部追加。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum AddSignRole {
  /** 非加签任务（原任务） */
  NONE,
  /** 加签任务（因加签产生的附加审批任务） */
  ADD_SIGN
}
