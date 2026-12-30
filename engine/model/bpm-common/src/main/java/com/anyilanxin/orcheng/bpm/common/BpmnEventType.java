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
package com.anyilanxin.orcheng.bpm.common;

/**
 * 事件相关流程元素的事件语义类型（消息、定时、错误等）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum BpmnEventType {
  /** 未指定（初始态） */
  UNSPECIFIED,
  /** 无事件定义的普通事件 */
  NONE,
  /** 消息事件 */
  MESSAGE,
  /** 定时事件 */
  TIMER,
  /** 错误事件 */
  ERROR,
  /** 升级事件 */
  ESCALATION,
  /** 信号事件 */
  SIGNAL,
  /** 链接事件 */
  LINK,
  /** 补偿事件 */
  COMPENSATION,
  /** 条件事件 */
  CONDITIONAL,
  /** 多重事件（非并行，单节点含多个 EventDefinition） */
  MULTIPLE,
  /** 取消事件（事务子流程专用；ordinal 上 wire 冻结，只能尾部追加） */
  CANCEL
}
