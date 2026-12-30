/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.propagation;

/**
 * 作用域冒泡传播结果。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public enum PropagationOutcome {
  /** 被中断型边界事件或中断型事件子流程捕获（宿主/容器将被终止，抛出者不再推进完成） */
  CAUGHT_INTERRUPTING,
  /** 被非中断型边界事件或非中断型事件子流程捕获（仅适用于 Escalation，抛出者继续正常完成） */
  CAUGHT_NON_INTERRUPTING,
  /** 未捕获且策略允许静默忽略（适用于 Escalation，BPMN 2.0.2 §10.4.5） */
  UNHANDLED_SILENT,
  /** 未捕获且已挂 Incident（适用于 Error，抛出者停留在 Incident 等待处置） */
  UNHANDLED_INCIDENT
}
