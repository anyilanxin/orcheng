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

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;

/**
 * 结束事件的运行时模型：支持普通结束、终止结束、消息结束（任务型或发布型）、信号结束、错误结束、升级结束、补偿结束与取消结束。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class BpmnEndEvent extends BpmnFlowNode {
  /** 终止结束事件标记 */
  private boolean terminateEndEvent;

  /** 任务属性（作为任务型结束事件时），未声明为 null */
  private BpmnJobProperties jobProperties;

  /** 消息发布属性（发布型消息结束事件），未声明为 null */
  private BpmnIntermediateThrowEvent.MessagePublishProperties messagePublishProperties;

  /** 信号载荷（信号结束事件），未声明为 null */
  private BpmnSignal signal;

  /** 错误载荷（错误结束事件），未声明为 null */
  private BpmnError error;

  /** 升级载荷（升级结束事件），未声明为 null */
  private BpmnEscalation escalation;

  /** 补偿载荷（补偿结束事件），未声明为 null */
  private BpmnCompensation compensation;

  /**
   * 以元素 id 构造结束事件。
   *
   * @param id 元素唯一标识
   */
  public BpmnEndEvent(final String id) {
    super(id);
  }

  /** 是否为普通结束事件。 */
  public boolean isNoneEndEvent() {
    return !isTerminateEndEvent()
        && !isCompensationEvent()
        && !isMessageEndEvent()
        && !isSignalEndEvent()
        && !isErrorEndEvent()
        && !isEscalationEndEvent()
        && !isCancelEndEvent();
  }

  /** 是否为消息结束事件（任务型或发布型）。 */
  public boolean isMessageEndEvent() {
    return jobProperties != null || messagePublishProperties != null;
  }

  /** 是否为信号结束事件。 */
  public boolean isSignalEndEvent() {
    return signal != null;
  }

  /** 是否为错误结束事件。 */
  public boolean isErrorEndEvent() {
    return getEventType() == BpmnEventType.ERROR;
  }

  /** 是否为升级结束事件。 */
  public boolean isEscalationEndEvent() {
    return getEventType() == BpmnEventType.ESCALATION;
  }

  /** 是否为取消结束事件。 */
  public boolean isCancelEndEvent() {
    return getEventType() == BpmnEventType.CANCEL;
  }

  /** 是否为终止结束事件。 */
  public boolean isTerminateEndEvent() {
    return terminateEndEvent;
  }

  /** 是否为补偿结束事件。 */
  public boolean isCompensationEvent() {
    return getEventType() == BpmnEventType.COMPENSATION;
  }

  /**
   * 标记为终止结束事件。
   *
   * @param terminateEndEvent 是否终止结束
   */
  public void setTerminateEndEvent(final boolean terminateEndEvent) {
    this.terminateEndEvent = terminateEndEvent;
  }

  /** 获取任务属性，未声明时返回 null。 */
  public BpmnJobProperties getJobProperties() {
    return jobProperties;
  }

  /**
   * 设置任务属性。
   *
   * @param jobProperties 任务属性
   */
  public void setJobProperties(final BpmnJobProperties jobProperties) {
    this.jobProperties = jobProperties;
  }

  /** 获取消息发布属性，未声明时返回 null。 */
  public BpmnIntermediateThrowEvent.MessagePublishProperties getMessagePublishProperties() {
    return messagePublishProperties;
  }

  public void setMessagePublishProperties(
      final BpmnIntermediateThrowEvent.MessagePublishProperties messagePublishProperties) {
    this.messagePublishProperties = messagePublishProperties;
  }

  /** 获取信号载荷，非信号结束事件返回 null。 */
  public BpmnSignal getSignal() {
    return signal;
  }

  public void setSignal(final BpmnSignal signal) {
    this.signal = signal;
  }

  /** 获取错误载荷，非错误结束事件返回 null。 */
  public BpmnError getError() {
    return error;
  }

  public void setError(final BpmnError error) {
    this.error = error;
  }

  /** 获取升级载荷，非升级结束事件返回 null。 */
  public BpmnEscalation getEscalation() {
    return escalation;
  }

  public void setEscalation(final BpmnEscalation escalation) {
    this.escalation = escalation;
  }

  /** 获取补偿载荷，非补偿结束事件返回 null。 */
  public BpmnCompensation getCompensation() {
    return compensation;
  }

  public void setCompensation(final BpmnCompensation compensation) {
    this.compensation = compensation;
  }
}
