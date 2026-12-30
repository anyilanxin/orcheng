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

import com.anyilanxin.orcheng.bpm.model.bpmn.impl.OrchengConstants;
import com.anyilanxin.orcheng.bpm.model.bpmn.impl.QueryImpl;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.BpmnModelElementInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.EventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ExtensionElements;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MessageEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ThrowEvent;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengPublishMessage;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ModelElementValidator;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResultCollector;
import java.util.Collection;
import java.util.Collections;

public class MessageThrowEventValidator implements ModelElementValidator<ThrowEvent> {

  @Override
  public Class<ThrowEvent> getElementType() {
    return ThrowEvent.class;
  }

  @Override
  public void validate(
      final ThrowEvent element, final ValidationResultCollector validationResultCollector) {
    IdentifiableBpmnElementValidator.validate(element, validationResultCollector);

    if (isMessageThrowEvent(element)) {
      final Collection<EventDefinition> allDefs = element.getEventDefinitions();
      final Collection<MessageEventDefinition> messageDefs =
          new QueryImpl<>(allDefs).filterByType(MessageEventDefinition.class).list();
      final Collection<OrchengTaskDefinition> taskDefinitionExtensions =
          getExtensionElementsByType(element.getExtensionElements(), OrchengTaskDefinition.class);

      if (allDefs.size() > 1) {
        if (!taskDefinitionExtensions.isEmpty()) {
          validationResultCollector.addError(
              0,
              String.format(
                  "Multiple throw event must not declare node-level 'orcheng:%s'",
                  OrchengConstants.ELEMENT_TASK_DEFINITION));
        }
        for (final MessageEventDefinition messageEventDefinition : messageDefs) {
          final Collection<OrchengPublishMessage> publishMessageExtensions =
              getExtensionElementsByType(
                  messageEventDefinition.getExtensionElements(), OrchengPublishMessage.class);
          if (publishMessageExtensions.size() != 1) {
            validationResultCollector.addError(
                0,
                String.format(
                    "Each message event definition in a multiple throw event must have exactly one 'orcheng:%s' extension element",
                    OrchengConstants.ELEMENT_PUBLISH_MESSAGE));
          }
          if (messageEventDefinition.getMessage() == null) {
            validationResultCollector.addError(0, "Must reference a message");
          } else if (messageEventDefinition.getMessage().getName() == null
              || messageEventDefinition.getMessage().getName().isBlank()) {
            validationResultCollector.addError(0, "Referenced message must have a non-blank name");
          }
        }
        return;
      }

      final MessageEventDefinition messageEventDefinition = messageDefs.iterator().next();
      final Collection<OrchengPublishMessage> publishMessageExtensions =
          getExtensionElementsByType(
              messageEventDefinition.getExtensionElements(), OrchengPublishMessage.class);

      // a message throw event must have either one task definition or publish message
      if (!hasExactlyOneExtension(publishMessageExtensions, taskDefinitionExtensions)) {
        validationResultCollector.addError(
            0,
            String.format(
                "Must have either one 'orcheng:%s' or one 'orcheng:%s' extension element",
                OrchengConstants.ELEMENT_PUBLISH_MESSAGE,
                OrchengConstants.ELEMENT_TASK_DEFINITION));
      } else {
        if (taskDefinitionExtensions.isEmpty() && messageEventDefinition.getMessage() == null) {
          validationResultCollector.addError(0, "Must reference a message");
        }
      }
    }
  }

  private boolean isMessageThrowEvent(final ThrowEvent element) {
    return element.getEventDefinitions().stream()
        .anyMatch(MessageEventDefinition.class::isInstance);
  }

  public <T extends BpmnModelElementInstance> Collection<T> getExtensionElementsByType(
      final ExtensionElements extensionElements, final Class<T> type) {
    if (extensionElements == null) {
      return Collections.emptyList();
    }
    return extensionElements.getChildElementsByType(type);
  }

  private boolean hasExactlyOneExtension(
      final Collection<OrchengPublishMessage> publishMessageExtensions,
      final Collection<OrchengTaskDefinition> taskDefinitionExtensions) {
    return publishMessageExtensions.size() == 1 && taskDefinitionExtensions.isEmpty()
        || publishMessageExtensions.isEmpty() && taskDefinitionExtensions.size() == 1;
  }
}
