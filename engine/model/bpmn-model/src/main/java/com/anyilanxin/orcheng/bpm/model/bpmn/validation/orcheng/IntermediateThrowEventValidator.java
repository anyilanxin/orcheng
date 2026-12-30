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
package com.anyilanxin.orcheng.bpm.model.bpmn.validation.orcheng;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.CompensateEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EscalationEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.IntermediateThrowEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.LinkEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ModelElementValidator;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResultCollector;
import java.util.Collection;

public class IntermediateThrowEventValidator
    implements ModelElementValidator<IntermediateThrowEvent> {

  @Override
  public Class<IntermediateThrowEvent> getElementType() {
    return IntermediateThrowEvent.class;
  }

  @Override
  public void validate(
      final IntermediateThrowEvent element,
      final ValidationResultCollector validationResultCollector) {
    IdentifiableBpmnElementValidator.validate(element, validationResultCollector);

    final Collection<EventDefinition> eventDefinitions = element.getEventDefinitions();
    if (eventDefinitions.size() > 1) {
      final boolean hasTaskDef =
          element.getExtensionElements() != null
              && !element
                  .getExtensionElements()
                  .getChildElementsByType(OrchengTaskDefinition.class)
                  .isEmpty();
      if (hasTaskDef) {
        validationResultCollector.addError(
            0, "Multiple intermediate throw event must not declare node-level taskDefinition");
      }
      for (final EventDefinition definition : eventDefinitions) {
        if (definition instanceof final SignalEventDefinition signalDef) {
          if (signalDef.getSignal() == null) {
            validationResultCollector.addError(
                0, "Signal event definition in multiple throw event must reference a signal");
          } else if (signalDef.getSignal().getName() == null
              || signalDef.getSignal().getName().isBlank()) {
            validationResultCollector.addError(
                0,
                "Signal event definition in multiple throw event must have a non-blank signal name");
          }
        } else if (!(definition instanceof MessageEventDefinition)) {
          validationResultCollector.addError(
              0,
              String.format(
                  "Multiple intermediate throw event only supports message and signal event definitions, found '%s'",
                  definition.getElementType().getInstanceType().getSimpleName()));
        }
      }
    } else if (eventDefinitions.size() == 1) {
      final EventDefinition single = eventDefinitions.iterator().next();
      if (!(single instanceof MessageEventDefinition)
          && !(single instanceof SignalEventDefinition)
          && !(single instanceof EscalationEventDefinition)
          && !(single instanceof CompensateEventDefinition)
          && !(single instanceof LinkEventDefinition)) {
        validationResultCollector.addError(
            0,
            String.format(
                "Intermediate throw event only supports message, signal, escalation, compensation, and link event definitions, found '%s'",
                single.getElementType().getInstanceType().getSimpleName()));
      } else if (single instanceof LinkEventDefinition && !element.getOutgoing().isEmpty()) {
        validationResultCollector.addError(
            0, "Link intermediate throw events must not have outgoing sequence flows.");
      }
    }
  }
}
