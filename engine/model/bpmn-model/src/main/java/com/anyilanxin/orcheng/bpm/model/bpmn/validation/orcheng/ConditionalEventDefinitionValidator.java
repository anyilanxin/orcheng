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

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.Condition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ConditionalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ModelElementValidator;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResultCollector;

/** BPMN 2.0.2 §10.5.5 Table 10.95：条件事件定义必须携带非空 condition 表达式。 */
public class ConditionalEventDefinitionValidator
    implements ModelElementValidator<ConditionalEventDefinition> {

  @Override
  public Class<ConditionalEventDefinition> getElementType() {
    return ConditionalEventDefinition.class;
  }

  @Override
  public void validate(
      final ConditionalEventDefinition element,
      final ValidationResultCollector validationResultCollector) {
    final Condition condition = element.getCondition();
    if (condition == null) {
      validationResultCollector.addError(
          0, "Conditional event definition must have a condition expression");
      return;
    }
    final String text = condition.getTextContent();
    if (text == null || text.isBlank()) {
      validationResultCollector.addError(
          0, "Conditional event definition condition expression must not be blank");
    }
  }
}
