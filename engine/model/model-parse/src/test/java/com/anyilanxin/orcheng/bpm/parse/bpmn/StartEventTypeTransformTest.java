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

import com.anyilanxin.orcheng.bpm.common.BpmnEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EndEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Escalation;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EscalationEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Process;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SequenceFlow;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.StartEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SubProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnStartEvent;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Phase 0 模型解析回归测试：StartEventTransformer 不覆写 SIGNAL / ERROR / ESCALATION 事件类型。 */
class StartEventTypeTransformTest {

  @Test
  void shouldPreserveSignalEventTypeOnProcessStartEvent() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("sigProc")
            .startEvent("sigStart")
            .signal("mySignal")
            .endEvent()
            .done();

    final BpmnProcess process = transformFirst(model);
    final BpmnStartEvent start = process.getElementById("sigStart", BpmnStartEvent.class);
    assertEquals(BpmnEventType.SIGNAL, start.getEventType());
    assertEquals("mySignal", start.getSignal().getSignalName());
  }

  @Test
  void shouldPreserveErrorAndEscalationEventTypesOnEventSubProcessStartEvents() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("errEscProc")
            .eventSubProcess("espError")
            .startEvent("errStart")
            .error("ERR_01")
            .endEvent()
            .done();
    final Process proc = model.getModelElementById("errEscProc");
    final StartEvent noneStart = model.newInstance(StartEvent.class);
    noneStart.setId("noneStart");
    proc.addChildElement(noneStart);
    final EndEvent noneEnd = model.newInstance(EndEvent.class);
    noneEnd.setId("noneEnd");
    proc.addChildElement(noneEnd);
    final SequenceFlow noneFlow = model.newInstance(SequenceFlow.class);
    noneFlow.setId("noneFlow");
    noneFlow.setSource(noneStart);
    noneFlow.setTarget(noneEnd);
    proc.addChildElement(noneFlow);
    final Escalation escalation = model.newInstance(Escalation.class);
    escalation.setId("escDef");
    escalation.setEscalationCode("ESC_01");
    model.getDefinitions().addChildElement(escalation);
    final SubProcess espEsc = model.newInstance(SubProcess.class);
    espEsc.setId("espEsc");
    espEsc.setTriggeredByEvent(true);
    proc.addChildElement(espEsc);
    final StartEvent escStart = model.newInstance(StartEvent.class);
    escStart.setId("escStart");
    final EscalationEventDefinition eed = model.newInstance(EscalationEventDefinition.class);
    eed.setId("eed1");
    eed.setEscalation(escalation);
    escStart.addChildElement(eed);
    espEsc.addChildElement(escStart);
    final EndEvent escEnd = model.newInstance(EndEvent.class);
    escEnd.setId("escEnd");
    espEsc.addChildElement(escEnd);
    final SequenceFlow escFlow = model.newInstance(SequenceFlow.class);
    escFlow.setId("escFlow");
    escFlow.setSource(escStart);
    escFlow.setTarget(escEnd);
    espEsc.addChildElement(escFlow);

    final BpmnProcess process = transformFirst(model);
    assertEquals(
        BpmnEventType.ERROR,
        process.getElementById("errStart", BpmnStartEvent.class).getEventType());
    assertEquals(
        BpmnEventType.ESCALATION,
        process.getElementById("escStart", BpmnStartEvent.class).getEventType());
    assertEquals(
        BpmnEventType.NONE,
        process.getElementById("noneStart", BpmnStartEvent.class).getEventType());
  }

  private static BpmnProcess transformFirst(final BpmnModelInstance model) {
    final BpmnTransformer transformer =
        BpmnFactory.createTransformer(BpmnFactory.createExpressionLanguage(null));
    final List<BpmnProcess> processes = transformer.transformDefinitions(model);
    assertEquals(1, processes.size());
    return processes.getFirst();
  }
}
