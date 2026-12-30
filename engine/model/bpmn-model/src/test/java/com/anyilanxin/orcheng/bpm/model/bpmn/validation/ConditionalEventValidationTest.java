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
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.validation.orcheng.OrchengDesignTimeValidators;
import com.anyilanxin.orcheng.bpm.model.xml.ModelValidationException;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResults;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Phase 1 条件事件 BPMN 2.0.2 模型校验测试。 */
class ConditionalEventValidationTest {

  private static ValidationResults validateXml(final String xml) {
    final BpmnModelInstance model =
        Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    return model.validate(OrchengDesignTimeValidators.VALIDATORS);
  }

  @Test
  void acceptsIntermediateCatchAndInterruptingAndNonInterruptingBoundary() {
    final String xml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="condProc" isExecutable="true">
            <bpmn:startEvent id="start"/>
            <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="catchCond"/>
            <bpmn:intermediateCatchEvent id="catchCond">
              <bpmn:conditionalEventDefinition id="ced1">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">amount &gt; 100</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:intermediateCatchEvent>
            <bpmn:sequenceFlow id="f2" sourceRef="catchCond" targetRef="sub1"/>
            <bpmn:subProcess id="sub1">
              <bpmn:startEvent id="subStart"/>
              <bpmn:sequenceFlow id="sf1" sourceRef="subStart" targetRef="subEnd"/>
              <bpmn:endEvent id="subEnd"/>
            </bpmn:subProcess>
            <bpmn:boundaryEvent id="bInt" attachedToRef="sub1" cancelActivity="true">
              <bpmn:outgoing>f4</bpmn:outgoing>
              <bpmn:conditionalEventDefinition id="ced2">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">cancel == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="bNonInt" attachedToRef="sub1" cancelActivity="false">
              <bpmn:outgoing>f5</bpmn:outgoing>
              <bpmn:conditionalEventDefinition id="ced3">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">notify == true</bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:boundaryEvent>
            <bpmn:sequenceFlow id="f3" sourceRef="sub1" targetRef="end1"/>
            <bpmn:sequenceFlow id="f4" sourceRef="bInt" targetRef="end2"/>
            <bpmn:sequenceFlow id="f5" sourceRef="bNonInt" targetRef="end3"/>
            <bpmn:endEvent id="end1"/>
            <bpmn:endEvent id="end2"/>
            <bpmn:endEvent id="end3"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    final ValidationResults results = validateXml(xml);
    assertThat(results.hasErrors())
        .as(
            () ->
                results.getResults().values().stream()
                    .flatMap(java.util.Collection::stream)
                    .map(r -> r.getElement().getElementType().getTypeName() + ": " + r.getMessage())
                    .toList()
                    .toString())
        .isFalse();
  }

  @Test
  void rejectsMissingOrBlankConditionExpression() {
    // 1. XML 缺 condition 节点：BPMN XSD 校验直接拒绝
    final String missingXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="condMissing" isExecutable="true">
            <bpmn:startEvent id="start"/>
            <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="catchCond"/>
            <bpmn:intermediateCatchEvent id="catchCond">
              <bpmn:conditionalEventDefinition id="ced1"/>
            </bpmn:intermediateCatchEvent>
            <bpmn:sequenceFlow id="f2" sourceRef="catchCond" targetRef="end1"/>
            <bpmn:endEvent id="end1"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    assertThrows(ModelValidationException.class, () -> validateXml(missingXml));

    // 2. 编程式构建缺 condition：ConditionalEventDefinitionValidator 拦截
    final BpmnModelInstance model =
        Bpmn.createExecutableProcess("condMissingApi")
            .startEvent()
            .intermediateCatchEvent(
                "catchCond",
                e -> e.conditionalEventDefinition().done())
            .endEvent()
            .done();
    assertThat(model.validate(OrchengDesignTimeValidators.VALIDATORS).hasErrors()).isTrue();

    // 3. 空白 condition：ConditionalEventDefinitionValidator 拦截
    final String blankXml =
        """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                          targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="condBlank" isExecutable="true">
            <bpmn:startEvent id="start"/>
            <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="catchCond"/>
            <bpmn:intermediateCatchEvent id="catchCond">
              <bpmn:conditionalEventDefinition id="ced1">
                <bpmn:condition xsi:type="bpmn:tFormalExpression">   </bpmn:condition>
              </bpmn:conditionalEventDefinition>
            </bpmn:intermediateCatchEvent>
            <bpmn:sequenceFlow id="f2" sourceRef="catchCond" targetRef="end1"/>
            <bpmn:endEvent id="end1"/>
          </bpmn:process>
        </bpmn:definitions>
        """;
    assertThat(validateXml(blankXml).hasErrors()).isTrue();
  }
}
