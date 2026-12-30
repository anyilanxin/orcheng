/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.bpm.model.bpmn.validation;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.IntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.StartEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.validation.orcheng.OrchengDesignTimeValidators;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResults;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Phase 1 非并行多重事件校验与 AbstractCatchEventBuilder.parallelMultiple() 修复测试。 */
class MultipleEventsValidationTest {

  @Test
  void catchEventBuilderParallelMultipleSetsFlagProperly() {
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("p-pm")
            .startEvent("s")
            .parallelMultiple()
            .message("m1")
            .endEvent("e")
            .done();
    final StartEvent s = model.getModelElementById("s");
    assertThat(s.isParallelMultiple()).isTrue();

    final ValidationResults results = validate(model);
    assertThat(results.hasErrors()).isTrue();
    assertThat(errorMessages(results)).anyMatch(msg -> msg.contains("parallelMultiple=true"));
  }

  @Test
  void rejectsParallelMultipleOnBoundaryAndIntermediateCatchEvents() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="msg1" name="m1"/>
          <bpmn:process id="p" isExecutable="true">
            <bpmn:startEvent id="s">
              <bpmn:outgoing>f1</bpmn:outgoing>
            </bpmn:startEvent>
            <bpmn:userTask id="t1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
            </bpmn:userTask>
            <bpmn:boundaryEvent id="b1" attachedToRef="t1" parallelMultiple="true">
              <bpmn:outgoing>f3</bpmn:outgoing>
              <bpmn:messageEventDefinition id="med1" messageRef="msg1"/>
            </bpmn:boundaryEvent>
            <bpmn:intermediateCatchEvent id="ic1" parallelMultiple="true">
              <bpmn:incoming>f2</bpmn:incoming>
              <bpmn:outgoing>f4</bpmn:outgoing>
              <bpmn:messageEventDefinition id="med2" messageRef="msg1"/>
            </bpmn:intermediateCatchEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="t1" targetRef="ic1"/>
            <bpmn:sequenceFlow id="f3" sourceRef="b1" targetRef="e1"/>
            <bpmn:sequenceFlow id="f4" sourceRef="ic1" targetRef="e2"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final ValidationResults results = validateXml(xml);
    assertThat(results.hasErrors()).isTrue();
    assertThat(errorMessages(results))
        .anyMatch(msg -> msg.contains("Parallel multiple boundary events"))
        .anyMatch(msg -> msg.contains("Parallel multiple intermediate catch events"));
  }

  @Test
  void acceptsMultipleThrowWithMessagesAndSignals() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="msg1" name="m1"/>
          <bpmn:message id="msg2" name="m2"/>
          <bpmn:signal id="sig1" name="s1"/>
          <bpmn:process id="p" isExecutable="true">
            <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
            <bpmn:intermediateThrowEvent id="th1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
              <bpmn:messageEventDefinition id="med1" messageRef="msg1">
                <bpmn:extensionElements>
                  <orcheng:publishMessage correlationKey="=orderId"/>
                </bpmn:extensionElements>
              </bpmn:messageEventDefinition>
              <bpmn:messageEventDefinition id="med2" messageRef="msg2">
                <bpmn:extensionElements>
                  <orcheng:publishMessage correlationKey="=customerId"/>
                </bpmn:extensionElements>
              </bpmn:messageEventDefinition>
              <bpmn:signalEventDefinition id="sed1" signalRef="sig1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="th1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="th1" targetRef="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final ValidationResults results = validateXml(xml);
    assertThat(results.hasErrors()).as(String.join("; ", errorMessages(results))).isFalse();
    final IntermediateThrowEvent th =
        parseXml(xml).getModelElementById("th1");
    assertThat(th.getEventDefinitions()).hasSize(3);
  }

  @Test
  void rejectsMultipleThrowWithLinkOrTaskDefinitionOrMissingPublishMessage() {
    final String xmlWithLink =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:signal id="sig1" name="s1"/>
          <bpmn:process id="p" isExecutable="true">
            <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
            <bpmn:intermediateThrowEvent id="th1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
              <bpmn:signalEventDefinition id="sed1" signalRef="sig1"/>
              <bpmn:linkEventDefinition id="led1" name="lnk1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="th1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="th1" targetRef="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    assertThat(errorMessages(validateXml(xmlWithLink)))
        .anyMatch(msg -> msg.contains("only supports message and signal"));

    final String xmlWithTaskDef =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="msg1" name="m1"/>
          <bpmn:signal id="sig1" name="s1"/>
          <bpmn:process id="p" isExecutable="true">
            <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
            <bpmn:intermediateThrowEvent id="th1">
              <bpmn:extensionElements>
                <orcheng:taskDefinition type="my-worker"/>
              </bpmn:extensionElements>
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
              <bpmn:messageEventDefinition id="med1" messageRef="msg1"/>
              <bpmn:signalEventDefinition id="sed1" signalRef="sig1"/>
            </bpmn:intermediateThrowEvent>
            <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="th1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="th1" targetRef="e"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    assertThat(errorMessages(validateXml(xmlWithTaskDef)))
        .anyMatch(msg -> msg.contains("taskDefinition"))
        .anyMatch(msg -> msg.contains("publishMessage"));
  }

  @Test
  void acceptsNonParallelMultipleStartAndBoundaryEventsAndRejectsInvalidCombinations() {
    final String validXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:orcheng="http://anyilanxin.com/orcheng/schema/bpmn/1.0"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="m1" name="startMsg1"/>
          <bpmn:message id="m2" name="bndMsg1">
            <bpmn:extensionElements>
              <orcheng:subscription correlationKey="=orderId"/>
            </bpmn:extensionElements>
          </bpmn:message>
          <bpmn:signal id="s1" name="startSig1"/>
          <bpmn:signal id="s2" name="bndSig1"/>
          <bpmn:process id="pMultiOk" isExecutable="true">
            <bpmn:startEvent id="stMulti">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd1" messageRef="m1"/>
              <bpmn:signalEventDefinition id="sd2" signalRef="s1"/>
              <bpmn:timerEventDefinition id="sd3">
                <bpmn:timeCycle>R3/PT10S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
              <bpmn:conditionalEventDefinition id="sd4">
                <bpmn:condition>=ready == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:startEvent>
            <bpmn:userTask id="t1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:outgoing>f2</bpmn:outgoing>
            </bpmn:userTask>
            <bpmn:boundaryEvent id="bInt" attachedToRef="t1" cancelActivity="true">
              <bpmn:outgoing>f3</bpmn:outgoing>
              <bpmn:messageEventDefinition id="bd1" messageRef="m2"/>
              <bpmn:timerEventDefinition id="bd2">
                <bpmn:timeDuration>PT5S</bpmn:timeDuration>
              </bpmn:timerEventDefinition>
              <bpmn:conditionalEventDefinition id="bd3">
                <bpmn:condition>=abort == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="bNonInt" attachedToRef="t1" cancelActivity="false">
              <bpmn:outgoing>f4</bpmn:outgoing>
              <bpmn:signalEventDefinition id="nb1" signalRef="s2"/>
              <bpmn:timerEventDefinition id="nb2">
                <bpmn:timeCycle>R3/PT2S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
              <bpmn:conditionalEventDefinition id="nb3">
                <bpmn:condition>=warn == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e3"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="stMulti" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="t1" targetRef="e1"/>
            <bpmn:sequenceFlow id="f3" sourceRef="bInt" targetRef="e2"/>
            <bpmn:sequenceFlow id="f4" sourceRef="bNonInt" targetRef="e3"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final ValidationResults ok = validateXml(validXml);
    assertThat(ok.hasErrors()).as(String.join("; ", errorMessages(ok))).isFalse();

    final String invalidXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:message id="mDup" name="dupMsg"/>
          <bpmn:error id="err1" name="err1" errorCode="E1"/>
          <bpmn:signal id="s1" name="sig1"/>
          <bpmn:process id="pMultiBad" isExecutable="true">
            <bpmn:startEvent id="stMulti1">
              <bpmn:outgoing>f1</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd1" messageRef="mDup"/>
              <bpmn:errorEventDefinition id="sd2" errorRef="err1"/>
            </bpmn:startEvent>
            <bpmn:startEvent id="stMulti2">
              <bpmn:outgoing>f2</bpmn:outgoing>
              <bpmn:messageEventDefinition id="sd3" messageRef="mDup"/>
              <bpmn:signalEventDefinition id="sd4" signalRef="s1"/>
            </bpmn:startEvent>
            <bpmn:userTask id="t1">
              <bpmn:incoming>f1</bpmn:incoming>
              <bpmn:incoming>f2</bpmn:incoming>
              <bpmn:outgoing>f3</bpmn:outgoing>
            </bpmn:userTask>
            <bpmn:boundaryEvent id="bBad" attachedToRef="t1" cancelActivity="true">
              <bpmn:outgoing>f4</bpmn:outgoing>
              <bpmn:errorEventDefinition id="bd1" errorRef="err1"/>
              <bpmn:timerEventDefinition id="bd2">
                <bpmn:timeCycle>R2/PT1S</bpmn:timeCycle>
              </bpmn:timerEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:endEvent id="e1"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
            <bpmn:endEvent id="e2"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
            <bpmn:sequenceFlow id="f1" sourceRef="stMulti1" targetRef="t1"/>
            <bpmn:sequenceFlow id="f2" sourceRef="stMulti2" targetRef="t1"/>
            <bpmn:sequenceFlow id="f3" sourceRef="t1" targetRef="e1"/>
            <bpmn:sequenceFlow id="f4" sourceRef="bBad" targetRef="e2"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final java.util.List<String> errs = errorMessages(validateXml(invalidXml));
    assertThat(errs)
        .anyMatch(msg -> msg.contains("Multiple start event only supports"))
        .anyMatch(msg -> msg.contains("dupMsg"))
        .anyMatch(msg -> msg.contains("Multiple boundary event only supports"))
        .anyMatch(msg -> msg.contains("Interrupting timer event with time cycle is not allowed"));
  }

  private static ValidationResults validateXml(final String xml) {
    return validate(parseXml(xml));
  }

  private static BpmnModelInstance parseXml(final String xml) {
    return Bpmn.readModelFromStream(
        new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
  }

  private static ValidationResults validate(final BpmnModelInstance model) {
    return model.validate(OrchengDesignTimeValidators.VALIDATORS);
  }

  private static java.util.List<String> errorMessages(final ValidationResults results) {
    return results.getResults().values().stream()
        .flatMap(java.util.Collection::stream)
        .map(r -> r.getMessage())
        .toList();
  }
}
