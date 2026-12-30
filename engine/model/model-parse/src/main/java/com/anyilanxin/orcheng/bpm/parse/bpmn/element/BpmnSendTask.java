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
package com.anyilanxin.orcheng.bpm.parse.bpmn.element;

/**
 * 发送任务的运行时模型：支持任务型（orcheng:taskDefinition）与发布型（orcheng:publishMessage）双模式。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnSendTask extends BpmnJobWorkerTask {
  /** 消息发布属性（发布型发送任务），未声明为 null */
  private BpmnIntermediateThrowEvent.MessagePublishProperties messagePublishProperties;

  public BpmnSendTask(final String id) {
    super(id);
  }

  /** 是否为发布型发送任务。 */
  public boolean isPublishMessage() {
    return messagePublishProperties != null;
  }

  public BpmnIntermediateThrowEvent.MessagePublishProperties getMessagePublishProperties() {
    return messagePublishProperties;
  }

  public void setMessagePublishProperties(
      final BpmnIntermediateThrowEvent.MessagePublishProperties messagePublishProperties) {
    this.messagePublishProperties = messagePublishProperties;
  }
}
