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
package com.anyilanxin.orcheng.protocol.business.record.command.conditional;

/** BPMN 2.0.2 条件事件订阅类型。 */
public enum ConditionalSubscriptionType {
  NULL(0),
  PROCESS_START_EVENT(1),
  ACTIVITY(2),
  BOUNDARY_EVENT(3),
  EVENT_SUB_PROCESS(4);

  private final int value;

  ConditionalSubscriptionType(final int value) {
    this.value = value;
  }

  public int getValue() {
    return value;
  }

  public static ConditionalSubscriptionType valueOf(final int value) {
    return switch (value) {
      case 1 -> PROCESS_START_EVENT;
      case 2 -> ACTIVITY;
      case 3 -> BOUNDARY_EVENT;
      case 4 -> EVENT_SUB_PROCESS;
      default -> NULL;
    };
  }
}
