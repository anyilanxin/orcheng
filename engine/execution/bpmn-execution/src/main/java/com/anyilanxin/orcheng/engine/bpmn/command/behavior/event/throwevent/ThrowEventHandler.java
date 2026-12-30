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
package com.anyilanxin.orcheng.engine.bpmn.command.behavior.event.throwevent;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.utils.Either;

/**
 * 抛出事件策略接口（Strategy）：按 {@link BpmnEventType} 独立封装中间抛出事件与结束事件的执行语义。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public interface ThrowEventHandler {

  /** 本策略处理的事件语义类型。 */
  BpmnEventType eventType();

  /**
   * 处理中间抛出事件。
   *
   * @return {@code Right(true)} 表示立即进入 {@code COMPLETING}；{@code Right(false)}
   *     表示等待异步回调（job/同步补偿）；{@code Left(reason)} 表示失败并挂 Incident
   */
  default Either<String, Boolean> handleIntermediateThrow(
      final BpmnIntermediateThrowEvent element, final ActivityContent activityContext) {
    throw new UnsupportedOperationException(
        "Event type " + eventType() + " is not supported on intermediate throw events");
  }

  /**
   * 处理结束抛出事件。
   *
   * @return {@code Right(true)} 表示立即进入 {@code COMPLETING}；{@code Right(false)}
   *     表示已由外部路径接管（中断/job/同步补偿/取消事务）；{@code Left(reason)} 表示失败并挂 Incident
   */
  default Either<String, Boolean> handleEndThrow(
      final BpmnEndEvent element, final ActivityContent activityContext) {
    throw new UnsupportedOperationException(
        "Event type " + eventType() + " is not supported on end events");
  }
}
