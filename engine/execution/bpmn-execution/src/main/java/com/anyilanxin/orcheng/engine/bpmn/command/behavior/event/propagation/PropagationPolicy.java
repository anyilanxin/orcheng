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

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;

/**
 * 作用域冒泡传播策略（Template Method + Strategy）：参数化 Error 与 Escalation 在同一查找链上的差异语义。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public interface PropagationPolicy {

  /** 匹配的事件类型（ERROR 或 ESCALATION）。 */
  BpmnEventType eventType();

  /** 读取捕获事件声明的静态匹配码；返回 null 或空串表示 catch-all。 */
  String catchCodeOf(BpmnCatchEventElement catchEvent);

  /** 未命中任何捕获处理器时的终局处置。 */
  PropagationOutcome onUnhandled(
      IncidentBehavior incidentBehavior,
      ActivityContent sourceContext,
      String thrownCode,
      String errorMessage);
}
