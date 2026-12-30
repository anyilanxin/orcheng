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

import static com.anyilanxin.orcheng.bpm.model.bpmn.util.ModelUtil.validateExecutionListenersDefinitionForElement;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ConditionalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SignalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.StartEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SubProcess;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.TimerEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengExecutionListener;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengExecutionListenerEventType;
import com.anyilanxin.orcheng.bpm.model.bpmn.util.ModelUtil;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ModelElementValidator;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResultCollector;
import java.util.Collection;
import java.util.List;

public class StartEventValidator implements ModelElementValidator<StartEvent> {
  private static final List<Class<? extends EventDefinition>> MULTIPLE_ALLOWED_DEFINITIONS =
      List.of(
          MessageEventDefinition.class,
          TimerEventDefinition.class,
          ConditionalEventDefinition.class,
          SignalEventDefinition.class);

  @Override
  public Class<StartEvent> getElementType() {
    return StartEvent.class;
  }

  @Override
  public void validate(
      final StartEvent element, final ValidationResultCollector validationResultCollector) {
    IdentifiableBpmnElementValidator.validate(element, validationResultCollector);
    if (element.isParallelMultiple()) {
      validationResultCollector.addError(
          0, "Parallel multiple start events (parallelMultiple=true) are not supported");
    }
    final Collection<EventDefinition> eventDefinitions = element.getEventDefinitions();
    final boolean inEventSubProcess =
        element.getParentElement() instanceof final SubProcess sub && sub.triggeredByEvent();
    if (eventDefinitions.size() == 1 && !inEventSubProcess) {
      final EventDefinition single = eventDefinitions.iterator().next();
      if (MULTIPLE_ALLOWED_DEFINITIONS.stream().noneMatch(type -> type.isInstance(single))) {
        validationResultCollector.addError(
            0,
            String.format(
                "Top-level start event only supports message, timer, conditional, and signal event definitions, found '%s'",
                single.getElementType().getInstanceType().getSimpleName()));
      }
    } else if (eventDefinitions.size() > 1 && !element.isParallelMultiple()) {
      for (final EventDefinition def : eventDefinitions) {
        if (MULTIPLE_ALLOWED_DEFINITIONS.stream().noneMatch(type -> type.isInstance(def))) {
          validationResultCollector.addError(
              0,
              String.format(
                  "Multiple start event only supports message, timer, conditional, and signal event definitions, found '%s'",
                  def.getElementType().getInstanceType().getSimpleName()));
        }
      }
      if (inEventSubProcess) {
        ModelUtil.verifyEventDefinition(
            element, error -> validationResultCollector.addError(0, error));
      }
    }

    validateExecutionListenersDefinitionForElement(
        element,
        validationResultCollector,
        listeners -> {
          final boolean startExecutionListenersDefined =
              listeners.stream()
                  .map(OrchengExecutionListener::getEventType)
                  .anyMatch(OrchengExecutionListenerEventType.start::equals);
          if (startExecutionListenersDefined) {
            validationResultCollector.addError(
                0, "Execution listeners of type 'start' are not supported by start events");
          }
        });
  }
}
