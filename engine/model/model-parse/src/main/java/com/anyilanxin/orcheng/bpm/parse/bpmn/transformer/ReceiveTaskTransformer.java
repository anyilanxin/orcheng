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
package com.anyilanxin.orcheng.bpm.parse.bpmn.transformer;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Message;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ReceiveTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnReceiveTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;

/**
 * 接收任务转换器：装配消息引用（inputMappings/outputMappings 由 FlowNodeTransformer 装配，边界事件由
 * BoundaryEventTransformer 挂载）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ReceiveTaskTransformer implements ElementTransformer<ReceiveTask> {

  @Override
  public Class<ReceiveTask> getType() {
    return ReceiveTask.class;
  }

  @Override
  public void transform(final ReceiveTask element, final BpmnTransformContext context) {
    final BpmnReceiveTask receiveTask =
        context.getCurrentProcess().getElementById(element.getId(), BpmnReceiveTask.class);
    final Message message = element.getMessage();
    if (message != null) {
      receiveTask.setMessage(context.getMessage(message.getId()));
      receiveTask.setEventType(BpmnEventType.MESSAGE);
    }
  }
}
