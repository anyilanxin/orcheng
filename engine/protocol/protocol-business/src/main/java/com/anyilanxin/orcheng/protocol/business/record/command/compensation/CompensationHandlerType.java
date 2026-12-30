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
package com.anyilanxin.orcheng.protocol.business.record.command.compensation;

/** 补偿处理器类型（按 BPMN 2.0.2 §10.4.5 / §13.3 优先级区分）。 */
public enum CompensationHandlerType {
  UNKNOWN,
  /** 活动自身挂载的补偿边界事件处理器 */
  BOUNDARY_HANDLER,
  /** 嵌入子流程/事务子流程内声明的补偿事件子流程 */
  EVENT_SUB_PROCESS,
  /** 未定义显式补偿处理器时的子流程/事务默认补偿（逆序补偿其内部已完成子活动） */
  DEFAULT_SUB_PROCESS
}
