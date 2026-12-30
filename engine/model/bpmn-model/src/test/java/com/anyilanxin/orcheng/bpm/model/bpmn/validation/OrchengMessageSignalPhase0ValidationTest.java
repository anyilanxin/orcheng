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
package com.anyilanxin.orcheng.bpm.model.bpmn.validation;

import static com.anyilanxin.orcheng.bpm.model.bpmn.validation.ExpectedValidationResult.expect;

import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Message;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Process;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ReceiveTask;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Signal;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.StartEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SubProcess;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Definitions;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EndEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SequenceFlow;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Phase 0 模型校验回归测试：ReceiveTask NPE、嵌套事件子流程校验、启动消息同/跨定义重名规则。 */
class OrchengMessageSignalPhase0ValidationTest {

  @Test
  @DisplayName("ReceiveTask without message and with message boundary event does not throw NPE")
  void receiveTaskWithoutMessageWithBoundaryEventDoesNotThrowNpe() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("process")
            .startEvent()
            .receiveTask("rt")
            .boundaryEvent("b")
            .message(m -> m.name("m1").orchengCorrelationKeyExpression("k"))
            .endEvent()
            .done();

    ProcessValidationUtil.assertThatProcessHasViolations(
        model, expect(ReceiveTask.class, "Must reference a message"));
  }

  @Test
  @DisplayName("ReceiveTask with message and boundary event without messageRef does not throw NPE")
  void receiveTaskWithBoundaryEventMissingMessageDoesNotThrowNpe() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("process")
            .startEvent()
            .receiveTask("rt")
            .message(m -> m.name("m1").orchengCorrelationKeyExpression("k"))
            .boundaryEvent("b")
            .messageEventDefinition()
            .messageEventDefinitionDone()
            .endEvent()
            .done();

    ProcessValidationUtil.assertThatProcessHasViolations(
        model, expect(MessageEventDefinition.class, "Must reference a message"));
  }

  @Test
  @DisplayName("Two different message elements with same name on start events in one process fail")
  void duplicateMessageStartEventNameInSameProcessFails() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("proc")
            .startEvent("start1")
            .message(m -> m.id("msg1").name("orderCreated"))
            .endEvent()
            .done();
    final Process process = model.getModelElementById("proc");
    final Definitions defs = model.getDefinitions();
    final Message msg2 = model.newInstance(Message.class);
    msg2.setId("msg2");
    msg2.setName("orderCreated");
    defs.addChildElement(msg2);
    final StartEvent start2 = model.newInstance(StartEvent.class);
    start2.setId("start2");
    final MessageEventDefinition def2 = model.newInstance(MessageEventDefinition.class);
    def2.setId("def2");
    def2.setMessage(msg2);
    start2.addChildElement(def2);
    process.addChildElement(start2);
    final EndEvent end2 = model.newInstance(EndEvent.class);
    end2.setId("end2");
    process.addChildElement(end2);
    final SequenceFlow flow2 = model.newInstance(SequenceFlow.class);
    flow2.setId("flow2");
    flow2.setSource(start2);
    flow2.setTarget(end2);
    process.addChildElement(flow2);

    ProcessValidationUtil.assertThatProcessHasViolations(
        model,
        expect(
            Process.class,
            "Multiple message event definitions with the same name 'orderCreated' are not allowed."));
  }

  @Test
  @DisplayName("Different processes in same definitions can share message start event name/ref")
  void sameStartMessageAcrossDifferentProcessesIsValid() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("proc1")
            .startEvent("s1")
            .message(m -> m.id("sharedMsg").name("orderCreated"))
            .endEvent("e1")
            .done();
    final Message sharedMsg = model.getModelElementById("sharedMsg");
    final Process proc2 = model.newInstance(Process.class);
    proc2.setId("proc2");
    proc2.setExecutable(true);
    model.getDefinitions().addChildElement(proc2);
    final StartEvent s2 = model.newInstance(StartEvent.class);
    s2.setId("s2");
    final MessageEventDefinition med = model.newInstance(MessageEventDefinition.class);
    med.setId("med2");
    med.setMessage(sharedMsg);
    s2.addChildElement(med);
    proc2.addChildElement(s2);
    final EndEvent e2 = model.newInstance(EndEvent.class);
    e2.setId("e2");
    proc2.addChildElement(e2);
    final SequenceFlow f2 = model.newInstance(SequenceFlow.class);
    f2.setId("f2");
    f2.setSource(s2);
    f2.setTarget(e2);
    proc2.addChildElement(f2);

    ProcessValidationUtil.assertThatProcessIsValid(model);
  }

  @Test
  @DisplayName("Message in nested event subprocess without subscription is rejected")
  void nestedEventSubProcessMessageValidationIsRecursive() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("proc")
            .startEvent()
            .subProcess("embedded")
            .embeddedSubProcess()
            .startEvent("embStart")
            .endEvent("embEnd")
            .subProcessDone()
            .endEvent()
            .done();
    final SubProcess embedded = model.getModelElementById("embedded");
    final SubProcess nestedEsp = model.newInstance(SubProcess.class);
    nestedEsp.setId("nestedEsp");
    nestedEsp.setTriggeredByEvent(true);
    embedded.addChildElement(nestedEsp);
    final Message msg = model.newInstance(Message.class);
    msg.setId("nestedMsgId");
    msg.setName("nestedMsg");
    model.getDefinitions().addChildElement(msg);
    final StartEvent espStart = model.newInstance(StartEvent.class);
    espStart.setId("espStart");
    final MessageEventDefinition med = model.newInstance(MessageEventDefinition.class);
    med.setId("nestedMed");
    med.setMessage(msg);
    espStart.addChildElement(med);
    nestedEsp.addChildElement(espStart);
    final EndEvent espEnd = model.newInstance(EndEvent.class);
    espEnd.setId("espEnd");
    nestedEsp.addChildElement(espEnd);
    final SequenceFlow espFlow = model.newInstance(SequenceFlow.class);
    espFlow.setId("espFlow");
    espFlow.setSource(espStart);
    espFlow.setTarget(espEnd);
    nestedEsp.addChildElement(espFlow);

    ProcessValidationUtil.assertThatProcessHasViolations(
        model,
        expect(Message.class, "Must have exactly one orcheng:subscription extension element"));
  }

  @Test
  @DisplayName("Signal referenced by two event subprocesses still validates empty name")
  void signalReferencedByMultipleEventSubProcessesStillValidates() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("proc")
            .eventSubProcess("esp1")
            .startEvent("s1")
            .signal(s -> s.id("sigShared").name(""))
            .endEvent("e1")
            .done();
    final Process proc = model.getModelElementById("proc");
    final SubProcess esp2 = model.newInstance(SubProcess.class);
    esp2.setId("esp2");
    esp2.setTriggeredByEvent(true);
    proc.addChildElement(esp2);
    final StartEvent s2 = model.newInstance(StartEvent.class);
    s2.setId("s2");
    final com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition sed =
        model.newInstance(
            com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition.class);
    sed.setId("sed2");
    sed.setSignal(model.getModelElementById("sigShared"));
    s2.addChildElement(sed);
    esp2.addChildElement(s2);
    final EndEvent e2 = model.newInstance(EndEvent.class);
    e2.setId("e2");
    esp2.addChildElement(e2);
    final SequenceFlow f2 = model.newInstance(SequenceFlow.class);
    f2.setId("f2");
    f2.setSource(s2);
    f2.setTarget(e2);
    esp2.addChildElement(f2);
    final StartEvent mainStart = model.newInstance(StartEvent.class);
    mainStart.setId("mainStart");
    proc.addChildElement(mainStart);
    final EndEvent mainEnd = model.newInstance(EndEvent.class);
    mainEnd.setId("mainEnd");
    proc.addChildElement(mainEnd);
    final SequenceFlow mainFlow = model.newInstance(SequenceFlow.class);
    mainFlow.setId("mainFlow");
    mainFlow.setSource(mainStart);
    mainFlow.setTarget(mainEnd);
    proc.addChildElement(mainFlow);

    ProcessValidationUtil.assertThatProcessHasViolations(
        model, expect(Signal.class, "Name must be present and not empty"));
  }
}
