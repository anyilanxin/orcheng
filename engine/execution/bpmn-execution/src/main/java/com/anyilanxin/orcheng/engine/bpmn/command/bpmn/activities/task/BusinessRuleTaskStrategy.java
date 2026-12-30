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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBusinessRuleTask;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;

/**
 * 业务规则任务执行策略（DMN 决策求值 / JobWorker 任务双分派）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
interface BusinessRuleTaskStrategy {
  void execute(BpmnBusinessRuleTask element, ActivityContent activityContext);
}
