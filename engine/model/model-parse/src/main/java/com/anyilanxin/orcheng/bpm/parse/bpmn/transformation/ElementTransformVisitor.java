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
package com.anyilanxin.orcheng.bpm.parse.bpmn.transformation;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.BpmnModelElementInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.traversal.TypeHierarchyVisitor;
import com.anyilanxin.orcheng.bpm.model.xml.type.ModelElementType;
import java.util.Map;

/**
 * 转换遍历访问者：对模型做深度优先遍历，元素类型已注册转换器时触发转换。
 *
 * <p>每次遍历持有不可变处理器映射与独立上下文，线程安全且无滞留引用（ENG-P2-37）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ElementTransformVisitor extends TypeHierarchyVisitor {
  /** 已注册的元素转换器（以其处理的元素类型为键，不可变） */
  private final Map<Class<?>, ElementTransformer<?>> transformHandlers;

  /** 当前转换上下文 */
  private final BpmnTransformContext context;

  public ElementTransformVisitor(
      final Map<Class<?>, ElementTransformer<?>> transformHandlers,
      final BpmnTransformContext context) {
    this.transformHandlers = transformHandlers;
    this.context = context;
  }

  /** 获取当前转换上下文。 */
  public BpmnTransformContext getContext() {
    return context;
  }

  /**
   * 遍历回调：当前元素类型已注册转换器时触发转换。
   *
   * @param implementedType 当前元素的模型类型
   * @param instance 当前遍历到的模型元素实例
   */
  @SuppressWarnings({"rawtypes", "unchecked"})
  @Override
  protected void visit(
      final ModelElementType implementedType, final BpmnModelElementInstance instance) {
    final ElementTransformer handler = transformHandlers.get(implementedType.getInstanceType());
    if (handler != null) {
      handler.transform(instance, context);
    }
  }
}
