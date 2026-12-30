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
package com.anyilanxin.orcheng.protocol.business.record.command.historycleanup;

/**
 * 历史清理触发来源：区分系统 TTL 到期自动触发与用户/控制台手动触发。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum HistoryCleanupTriggerSource {
  /** 系统 TTL 到期调度触发 */
  SYSTEM,
  /** 用户/控制台手动触发清空指定已完结历史流程实例 */
  USER
}
