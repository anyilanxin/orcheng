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
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SendTask;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengPublishMessage;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnMessage;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSendTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;

/**
 * 发送任务转换器：兼容任务型（orcheng:taskDefinition）与发布型（orcheng:publishMessage）双模式。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class SendTaskTransformer implements ElementTransformer<SendTask> {

  @Override
  public Class<SendTask> getType() {
    return SendTask.class;
  }

  @Override
  public void transform(final SendTask element, final BpmnTransformContext context) {
    final BpmnSendTask sendTask =
        context.getCurrentProcess().getElementById(element.getId(), BpmnSendTask.class);
    final OrchengTaskDefinition taskDefinition =
        element.getSingleExtensionElement(OrchengTaskDefinition.class);
    if (taskDefinition != null) {
      BpmnJobProperties jobProperties = sendTask.getJobProperties();
      if (jobProperties == null) {
        jobProperties = new BpmnJobProperties();
        sendTask.setJobProperties(jobProperties);
      }
      JobWorkerTaskTransformer.applyTaskDefinition(jobProperties, taskDefinition, context);
      return;
    }
    final OrchengPublishMessage publishMessage =
        element.getSingleExtensionElement(OrchengPublishMessage.class);
    final Message message = element.getMessage();
    if (publishMessage != null && message != null) {
      final BpmnMessage bpmnMessage = context.getMessage(message.getId());
      sendTask.setMessagePublishProperties(
          IntermediateThrowEventTransformer.applyPublishMessage(
              bpmnMessage, publishMessage, context));
      sendTask.setEventType(BpmnEventType.MESSAGE);
    }
  }
}
