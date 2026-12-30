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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnIntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.bpm.parse.exception.BpmnParseException;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Phase 1 多重事件模型解析测试：全量保留子定义列表、静态名提前求值与向后兼容。 */
class MultipleEventsTransformTest {

  @Test
  void transformsMultipleStartBoundaryAndIntermediateThrowEvents() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="msg1" name="orderCreated"/>
          <bpmn:message id="msg2" name="auditNotified"/>
          <bpmn:signal id="sig1" name="startSig"/>
          <bpmn:signal id="sig2" name="throwSig"/>
          <bpmn:process id="multi-proc" isExecutable="true">
            <bpmn:startEvent id="sMulti">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd1" messageRef="msg1"/>
              <bpmn:signalEventDefinition id="sd2" signalRef="sig1"/>
              <bpmn:conditionalEventDefinition id="sd3">
                <bpmn:condition>=ready == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:startEvent>
            <bpmn:userTask id="t1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
            </bpmn:userTask>
            <bpmn:boundaryEvent id="bMulti" attachedToRef="t1" cancelActivity="false">
              <bpmn:outgoing>f3</bpmn:outgoing>
              <bpmn:timerEventDefinition id="bd1">
                <bpmn:timeDuration>PT10S</bpmn:timeDuration>
              </bpmn:timerEventDefinition>
              <bpmn:signalEventDefinition id="bd2" signalRef="sig2"/>
            </bpmn:boundaryEvent>
            <bpmn:intermediateThrowEvent id="thMulti">
              <bpmn:incoming>f2</bpmn:incoming>
              <bpmn:outgoing>f4</bpmn:outgoing>
              <bpmn:messageEventDefinition id="td1" messageRef="msg2">
                <bpmn:extensionElements>
                  <orcheng:publishMessage correlationKey="=orderId"/>
                </bpmn:extensionElements>
              </bpmn:messageEventDefinition>
              <bpmn:signalEventDefinition id="td2" signalRef="sig2"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="sMulti" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="t1" targetRef="thMulti"/>
            <bpmn:sequenceFlow id="f3" sourceRef="bMulti" targetRef="e1"/>
            <bpmn:sequenceFlow id="f4" sourceRef="thMulti" targetRef="e2"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnModelInstance model =
        Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    final BpmnProcess process =
        new BpmnTransformer(ScriptEngineFactory.createScriptEngine())
            .transformDefinitions(model)
            .getFirst();

    final BpmnStartEvent start = process.getElementById("sMulti", BpmnStartEvent.class);
    assertNotNull(start);
    assertTrue(start.isMultiple());
    assertFalse(start.isNone());
    assertEquals(BpmnEventType.MULTIPLE, start.getEventType());
    assertEquals(3, start.getEventDefinitions().size());
    assertEquals(0, start.getEventDefinitions().get(0).getIndex());
    assertEquals("orderCreated", start.getEventDefinitions().get(0).getMessage().getMessageName());
    assertEquals(1, start.getEventDefinitions().get(1).getIndex());
    assertEquals("startSig", start.getEventDefinitions().get(1).getSignal().getSignalName());
    assertEquals(2, start.getEventDefinitions().get(2).getIndex());
    assertTrue(start.getEventDefinitions().get(2).isConditional());
    // 向后兼容主字段
    assertNotNull(start.getMessage());

    final BpmnBoundaryEvent boundary = process.getElementById("bMulti", BpmnBoundaryEvent.class);
    assertNotNull(boundary);
    assertTrue(boundary.isMultiple());
    assertFalse(boundary.isInterrupting());
    assertFalse(boundary.isParallelMultiple());
    assertEquals(BpmnEventType.MULTIPLE, boundary.getEventType());
    assertEquals(2, boundary.getEventDefinitions().size());
    assertTrue(boundary.getEventDefinitions().get(0).isTimer());
    assertTrue(boundary.getEventDefinitions().get(1).isSignal());
    assertNotNull(boundary.resolveTimerProperties(0));
    assertEquals(null, boundary.resolveTimerProperties(1));
    assertEquals(null, boundary.resolveTimerProperties(99));
    assertNotNull(start.resolveCondition(2));
    assertEquals(null, start.resolveCondition(0));

    final BpmnIntermediateThrowEvent throwEvt =
        process.getElementById("thMulti", BpmnIntermediateThrowEvent.class);
    assertNotNull(throwEvt);
    assertTrue(throwEvt.isMultipleThrowEvent());
    assertFalse(throwEvt.isNoneThrowEvent());
    assertEquals(BpmnEventType.MULTIPLE, throwEvt.getEventType());
    assertEquals(2, throwEvt.getThrowDefinitions().size());
    assertTrue(throwEvt.getThrowDefinitions().get(0).isMessage());
    assertEquals(
        "auditNotified",
        throwEvt.getThrowDefinitions().get(0).getMessagePublishProperties().getMessageName());
    assertTrue(throwEvt.getThrowDefinitions().get(1).isSignal());
    assertEquals("throwSig", throwEvt.getThrowDefinitions().get(1).getSignal().getSignalName());
  }

  @Test
  void evaluatesStaticMessageAndSignalExpressionsOnMultipleProcessStartEvent() {
    final String validXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="mStatic" name="=&quot;evalMsg&quot;"/>
          <bpmn:signal id="sStatic" name="=&quot;evalSig&quot;"/>
          <bpmn:process id="multi-eval" isExecutable="true">
            <bpmn:startEvent id="sMulti">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd1" messageRef="mStatic"/>
              <bpmn:signalEventDefinition id="sd2" signalRef="sStatic"/>
            </bpmn:startEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="sMulti" targetRef="e1"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnModelInstance validModel =
        Bpmn.readModelFromStream(
            new ByteArrayInputStream(validXml.getBytes(StandardCharsets.UTF_8)));
    final BpmnProcess process =
        new BpmnTransformer(ScriptEngineFactory.createScriptEngine())
            .transformDefinitions(validModel)
            .getFirst();
    final BpmnStartEvent start = process.getElementById("sMulti", BpmnStartEvent.class);
    assertEquals("evalMsg", start.getEventDefinitions().get(0).getMessage().getMessageName());
    assertEquals("evalSig", start.getEventDefinitions().get(1).getSignal().getSignalName());

    final String badXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="mOk" name="staticOk"/>
          <bpmn:signal id="sBad" name="=missingVar"/>
          <bpmn:process id="multi-bad" isExecutable="true">
            <bpmn:startEvent id="sMulti">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd1" messageRef="mOk"/>
              <bpmn:signalEventDefinition id="sd2" signalRef="sBad"/>
            </bpmn:startEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="sMulti" targetRef="e1"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnModelInstance badModel =
        Bpmn.readModelFromStream(new ByteArrayInputStream(badXml.getBytes(StandardCharsets.UTF_8)));
    assertThrows(
        BpmnParseException.class,
        () ->
            new BpmnTransformer(ScriptEngineFactory.createScriptEngine())
                .transformDefinitions(badModel));
  }
}
