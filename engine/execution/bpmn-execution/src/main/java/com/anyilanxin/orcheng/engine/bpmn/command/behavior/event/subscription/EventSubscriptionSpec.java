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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.subscription;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSignal;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;

/** 单条捕获事件定义快照（统一单定义与 {@code Multiple} 子定义）。 */
public record EventSubscriptionSpec(
    boolean isTimer,
    boolean isMessage,
    boolean isSignal,
    boolean isConditional,
    boolean isLink,
    BpmnCatchEventElement.TimerProperties timerProperties,
    BpmnMessage message,
    BpmnSignal signal,
    ScriptExpression condition,
    int eventDefinitionIndex) {}
