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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.bpm.parse.bpmn.transformer;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.InclusiveGateway;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SequenceFlow;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBranchingGateway;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnSequenceFlow;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformContext;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.ElementTransformer;

/** 包容网关转换器：装配默认流（所有条件分支都未命中时的走向）。 */
public final class InclusiveGatewayTransformer implements ElementTransformer<InclusiveGateway> {

  @Override
  public Class<InclusiveGateway> getType() {
    return InclusiveGateway.class;
  }

  @Override
  public void transform(final InclusiveGateway element, final BpmnTransformContext context) {
    final SequenceFlow defaultFlowElement = element.getDefault();
    if (defaultFlowElement == null) {
      return;
    }
    final BpmnBranchingGateway gateway =
        context.getCurrentProcess().getElementById(element.getId(), BpmnBranchingGateway.class);
    gateway.setDefaultFlow(
        context
            .getCurrentProcess()
            .getElementById(defaultFlowElement.getId(), BpmnSequenceFlow.class));
  }
}
