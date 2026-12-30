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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBoundaryEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnCatchEventElement;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Phase 1 条件事件模型解析测试。 */
class ConditionalEventTransformTest {

  @Test
  void transformsStartIntermediateCatchAndBoundaryConditionalEvents() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="condParse" isExecutable="true">
            <bpmn:startEvent id="sCond">
              <bpmn:conditionalEventDefinition id="c0">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">=ready == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:startEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="sCond" targetRef="icCond"/>
            <bpmn:intermediateCatchEvent id="icCond">
              <bpmn:conditionalEventDefinition id="c1">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">=amount &gt; 100</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:intermediateCatchEvent>
            <bpmn:sequenceFlow id="f2" sourceRef="icCond" targetRef="u1"/>
            <bpmn:userTask id="u1"/>
            <bpmn:boundaryEvent id="bInt" attachedToRef="u1" cancelActivity="true">
              <bpmn:conditionalEventDefinition id="c2">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">=abort == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="bNonInt" attachedToRef="u1" cancelActivity="false">
              <bpmn:conditionalEventDefinition id="c3">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">=warn == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:sequenceFlow id="f3" sourceRef="u1" targetRef="end1"/>
            <bpmn:sequenceFlow id="f4" sourceRef="bInt" targetRef="end2"/>
            <bpmn:sequenceFlow id="f5" sourceRef="bNonInt" targetRef="end3"/>
            <bpmn:endEvent id="end1"/>
            <bpmn:endEvent id="end2"/>
            <bpmn:endEvent id="end3"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final BpmnModelInstance model =
        Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    final BpmnProcess process =
        new BpmnTransformer(ScriptEngineFactory.createScriptEngine())
            .transformDefinitions(model)
            .getFirst();

    final BpmnStartEvent start = process.getElementById("sCond", BpmnStartEvent.class);
    assertTrue(start.isConditional());
    assertFalse(start.isNone());
    assertEquals(BpmnEventType.CONDITIONAL, start.getEventType());
    assertNotNull(start.getCondition());

    final BpmnCatchEventElement ic = process.getElementById("icCond", BpmnCatchEventElement.class);
    assertTrue(ic.isConditional());
    assertFalse(ic.isNone());
    assertEquals(BpmnEventType.CONDITIONAL, ic.getEventType());
    assertNotNull(ic.getCondition());

    final BpmnBoundaryEvent bInt = process.getElementById("bInt", BpmnBoundaryEvent.class);
    assertTrue(bInt.isConditional());
    assertTrue(bInt.isInterrupting());
    assertEquals(BpmnEventType.CONDITIONAL, bInt.getEventType());

    final BpmnBoundaryEvent bNonInt = process.getElementById("bNonInt", BpmnBoundaryEvent.class);
    assertTrue(bNonInt.isConditional());
    assertFalse(bNonInt.isInterrupting());
    assertEquals(BpmnEventType.CONDITIONAL, bNonInt.getEventType());
  }
}
