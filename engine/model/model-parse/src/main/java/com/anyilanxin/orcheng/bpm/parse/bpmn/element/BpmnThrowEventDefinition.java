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
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent.MessagePublishProperties;

/** 中间抛出事件节点下的单条事件定义（支持多重抛出事件按声明顺序保留全部子定义）。 */
public final class BpmnThrowEventDefinition {
  private final int index;
  private final String eventDefinitionId;
  private BpmnEventType eventType;
  private MessagePublishProperties messagePublishProperties;
  private BpmnSignal signal;
  private BpmnLink link;
  private BpmnEscalation escalation;
  private BpmnCompensation compensation;

  public BpmnThrowEventDefinition(final int index, final String eventDefinitionId) {
    this.index = index;
    this.eventDefinitionId = eventDefinitionId;
  }

  public int getIndex() {
    return index;
  }

  public String getEventDefinitionId() {
    return eventDefinitionId;
  }

  public BpmnEventType getEventType() {
    return eventType;
  }

  public void setEventType(final BpmnEventType eventType) {
    this.eventType = eventType;
  }

  public boolean isMessage() {
    return messagePublishProperties != null;
  }

  public MessagePublishProperties getMessagePublishProperties() {
    return messagePublishProperties;
  }

  public void setMessagePublishProperties(final MessagePublishProperties messagePublishProperties) {
    this.messagePublishProperties = messagePublishProperties;
  }

  public boolean isSignal() {
    return signal != null;
  }

  public BpmnSignal getSignal() {
    return signal;
  }

  public void setSignal(final BpmnSignal signal) {
    this.signal = signal;
  }

  public boolean isLink() {
    return link != null;
  }

  public BpmnLink getLink() {
    return link;
  }

  public void setLink(final BpmnLink link) {
    this.link = link;
  }

  public boolean isEscalation() {
    return escalation != null;
  }

  public BpmnEscalation getEscalation() {
    return escalation;
  }

  public void setEscalation(final BpmnEscalation escalation) {
    this.escalation = escalation;
  }

  public boolean isCompensation() {
    return compensation != null;
  }

  public BpmnCompensation getCompensation() {
    return compensation;
  }

  public void setCompensation(final BpmnCompensation compensation) {
    this.compensation = compensation;
  }
}
