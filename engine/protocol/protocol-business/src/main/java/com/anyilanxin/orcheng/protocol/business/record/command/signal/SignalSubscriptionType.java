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
package com.anyilanxin.orcheng.protocol.business.record.command.signal;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum SignalSubscriptionType {
  PROCESS_START_EVENT,
  ACTIVITY,
  BOUNDARY_EVENT,
  /** 尾部追加默认值，保持既有 ordinal 不变。 */
  NULL,
  /** 尾部追加，保持既有 ordinal 不变。 */
  EVENT_SUB_PROCESS,
}
