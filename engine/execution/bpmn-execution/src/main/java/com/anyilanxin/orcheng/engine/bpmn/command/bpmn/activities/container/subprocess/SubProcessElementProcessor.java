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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.container.subprocess;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;

/**
 * 嵌入子流程元素处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class SubProcessElementProcessor extends AbstractSubProcessElementProcessor {

  public SubProcessElementProcessor(final LogEventWriter writer) {
    super(writer);
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.SUB_PROCESS;
  }

  @Override
  protected String containerLabel() {
    return "嵌入子流程";
  }
}
