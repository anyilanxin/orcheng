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
package com.anyilanxin.orcheng.bpm.parse.bpmn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEndEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnEventBasedGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnReceiveTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSendTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Phase 1 模型解析测试：ReceiveTask、SendTask 双模式、EndEvent(Message/Signal)、EventBasedGateway。 */
class Phase1ElementsTransformTest {

  @Test
  void shouldTransformReceiveTaskWithMessageIoAndBoundaryEvent() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("recvProc")
            .startEvent("start")
            .receiveTask("recv")
            .message(m -> m.name("orderMsg").orchengCorrelationKeyExpression("orderId"))
            .orchengInputExpression("srcVal", "localIn")
            .orchengOutputExpression("payload", "orderPayload")
            .boundaryEvent("bTimer")
            .timerWithDuration("PT5M")
            .endEvent("timeoutEnd")
            .moveToActivity("recv")
            .endEvent("end")
            .done();

    final BpmnProcess process = transformFirst(model);
    final BpmnReceiveTask receiveTask = process.getElementById("recv", BpmnReceiveTask.class);
    assertEquals(BpmnEventType.MESSAGE, receiveTask.getEventType());
    assertNotNull(receiveTask.getMessage());
    assertEquals("orderMsg", receiveTask.getMessage().getMessageName());
    assertNotNull(receiveTask.getMessage().getCorrelationKeyExpression());
    assertNotNull(receiveTask.getInputMappings());
    assertNotNull(receiveTask.getOutputMappings());
    assertEquals(1, receiveTask.getBoundaryEvents().size());
    assertEquals("bTimer", receiveTask.getBoundaryEvents().getFirst().getId());
  }

  @Test
  void shouldTransformSendTaskInJobAndPublishModes() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("sendProc")
            .startEvent("start")
            .sendTask("sendJob")
            .orchengJobType("email-worker")
            .sendTask("sendPub")
            .message(m -> m.name("notifyMsg").orchengCorrelationKeyExpression("userId"))
            .endEvent("end")
            .done();

    final BpmnProcess process = transformFirst(model);
    final BpmnSendTask sendJob = process.getElementById("sendJob", BpmnSendTask.class);
    assertNotNull(sendJob.getJobProperties());
    assertNull(sendJob.getMessagePublishProperties());
    assertFalse(sendJob.isPublishMessage());

    final BpmnSendTask sendPub = process.getElementById("sendPub", BpmnSendTask.class);
    assertTrue(sendPub.isPublishMessage());
    assertNotNull(sendPub.getMessagePublishProperties());
    assertNull(sendPub.getJobProperties());
    assertEquals(BpmnEventType.MESSAGE, sendPub.getEventType());
    assertEquals("notifyMsg", sendPub.getMessagePublishProperties().getMessageName());
    assertNotNull(sendPub.getMessagePublishProperties().getCorrelationKeyExpression());
  }

  @Test
  void shouldTransformEndEventVariants() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("endProc")
            .startEvent("start")
            .parallelGateway("split")
            .endEvent("msgJobEnd")
            .message("msg-job")
            .orchengJobType("msg-end-worker")
            .moveToLastGateway()
            .endEvent("msgPubEnd")
            .message(m -> m.name("msg-pub").orchengCorrelationKeyExpression("cid"))
            .moveToLastGateway()
            .endEvent("sigEnd")
            .signal("done-sig")
            .moveToLastGateway()
            .endEvent("termEnd")
            .terminate()
            .moveToLastGateway()
            .endEvent("noneEnd")
            .done();

    final BpmnProcess process = transformFirst(model);

    final BpmnEndEvent msgJobEnd = process.getElementById("msgJobEnd", BpmnEndEvent.class);
    assertTrue(msgJobEnd.isMessageEndEvent());
    assertFalse(msgJobEnd.isNoneEndEvent());
    assertNotNull(msgJobEnd.getJobProperties());
    assertNull(msgJobEnd.getMessagePublishProperties());

    final BpmnEndEvent msgPubEnd = process.getElementById("msgPubEnd", BpmnEndEvent.class);
    assertTrue(msgPubEnd.isMessageEndEvent());
    assertFalse(msgPubEnd.isNoneEndEvent());
    assertNull(msgPubEnd.getJobProperties());
    assertNotNull(msgPubEnd.getMessagePublishProperties());
    assertEquals("msg-pub", msgPubEnd.getMessagePublishProperties().getMessageName());

    final BpmnEndEvent sigEnd = process.getElementById("sigEnd", BpmnEndEvent.class);
    assertTrue(sigEnd.isSignalEndEvent());
    assertFalse(sigEnd.isNoneEndEvent());
    assertEquals("done-sig", sigEnd.getSignal().getSignalName());

    final BpmnEndEvent termEnd = process.getElementById("termEnd", BpmnEndEvent.class);
    assertTrue(termEnd.isTerminateEndEvent());
    assertFalse(termEnd.isNoneEndEvent());

    final BpmnEndEvent noneEnd = process.getElementById("noneEnd", BpmnEndEvent.class);
    assertTrue(noneEnd.isNoneEndEvent());
    assertFalse(noneEnd.isMessageEndEvent());
    assertFalse(noneEnd.isSignalEndEvent());
  }

  @Test
  void shouldTransformIntermediateThrowPublishMessageWithoutTimeToLive() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("throwProc")
            .startEvent("start")
            .intermediateThrowEvent("throwMsg")
            .message(m -> m.name("alertMsg").orchengCorrelationKeyExpression("orderId"))
            .endEvent("end")
            .done();

    final BpmnProcess process = transformFirst(model);
    final BpmnIntermediateThrowEvent throwEvent =
        process.getElementById("throwMsg", BpmnIntermediateThrowEvent.class);
    assertTrue(throwEvent.isMessageThrowEvent());
    assertNotNull(throwEvent.getMessagePublishProperties());
    assertEquals("alertMsg", throwEvent.getMessagePublishProperties().getMessageName());
    assertNotNull(throwEvent.getMessagePublishProperties().getCorrelationKeyExpression());
  }

  @Test
  void shouldCollectOutgoingCatchEventsOnEventBasedGatewayAndMarkThem() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("ebgProc")
            .startEvent("start")
            .eventBasedGateway("ebg")
            .intermediateCatchEvent("catchMsg")
            .message(m -> m.name("payMsg").orchengCorrelationKeyExpression("orderId"))
            .endEvent("endMsg")
            .moveToNode("ebg")
            .intermediateCatchEvent("catchTimer")
            .timerWithDuration("PT10M")
            .endEvent("endTimer")
            .moveToNode("ebg")
            .intermediateCatchEvent("catchSig")
            .signal("cancelSig")
            .endEvent("endSig")
            .done();

    final BpmnProcess process = transformFirst(model);
    final BpmnEventBasedGateway gateway =
        process.getElementById("ebg", BpmnEventBasedGateway.class);
    assertEquals(3, gateway.getEvents().size());
    assertEquals(Set.of("catchMsg", "catchTimer", "catchSig"), Set.copyOf(gateway.getEventIds()));

    for (final String id : List.of("catchMsg", "catchTimer", "catchSig")) {
      final BpmnCatchEventElement catchEvent =
          process.getElementById(id, BpmnCatchEventElement.class);
      assertTrue(catchEvent.isConnectedToEventBasedGateway(), id + " should be marked");
    }
  }

  private static BpmnProcess transformFirst(final BpmnModelInstance model) {
    final BpmnTransformer transformer =
        BpmnFactory.createTransformer(BpmnFactory.createExpressionLanguage(null));
    final List<BpmnProcess> processes = transformer.transformDefinitions(model);
    assertEquals(1, processes.size());
    return processes.getFirst();
  }
}
