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
package com.anyilanxin.orcheng.bpm.parse.dmn.transformation;

import com.anyilanxin.orcheng.bpm.model.dmn.Dmn;
import com.anyilanxin.orcheng.bpm.model.dmn.DmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.dmn.traversal.ModelWalker;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformer.*;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

/**
 * DMN 模型转换入口：将 DMN XML 模型分五个阶段（每阶段一次全量遍历）转换为运行时决策需求图（DRG）。
 *
 * <p>阶段顺序：基础表达式元素 → 决策表列与规则行 → 决策表与封装逻辑 → 决策与业务知识模型 → 信息/知识依赖装配。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DmnTransformer {
  /** 步骤 1：基础表达式与定义元素 */
  private final Map<Class<?>, ModelElementTransformer<?>> step1Handlers;

  /** 步骤 2：决策表列与规则行 */
  private final Map<Class<?>, ModelElementTransformer<?>> step2Handlers;

  /** 步骤 3：决策表 */
  private final Map<Class<?>, ModelElementTransformer<?>> step3Handlers;

  /** 步骤 4：封装逻辑（依赖步骤 3 的决策表与步骤 1 的字面表达式） */
  private final Map<Class<?>, ModelElementTransformer<?>> step4Handlers;

  /** 步骤 5：装配决策与业务知识模型 */
  private final Map<Class<?>, ModelElementTransformer<?>> step5Handlers;

  /** 步骤 6：装配信息依赖与知识依赖 */
  private final Map<Class<?>, ModelElementTransformer<?>> step6Handlers;

  /** 表达式编译引擎（把 DMN 表达式编译为可执行脚本） */
  private final ScriptEngine expressionLanguage;

  /**
   * 构造转换器，并按依赖顺序为六个阶段各注册一组不可变元素转换器（无状态、线程安全）。
   *
   * @param expressionLanguage 用于编译 DMN 表达式的脚本引擎
   */
  public DmnTransformer(final ScriptEngine expressionLanguage) {
    this.expressionLanguage = expressionLanguage;
    step1Handlers =
        handlersOf(
            new VariableTransformer(),
            new LiteralExpressionTransformer(),
            new InputExpressionTransformer(),
            new InputEntryTransformer(),
            new OutputEntryTransformer(),
            new DefinitionsTransformer());
    step2Handlers =
        handlersOf(new InputTransformer(), new OutputTransformer(), new RuleTransformer());
    step3Handlers = handlersOf(new DecisionTableTransformer());
    step4Handlers = handlersOf(new EncapsulatedLogicTransformer());
    step5Handlers = handlersOf(new BusinessKnowledgeModelTransformer(), new DecisionTransformer());
    step6Handlers =
        handlersOf(new InformationRequirementTransformer(), new KnowledgeRequirementTransformer());
  }

  private static Map<Class<?>, ModelElementTransformer<?>> handlersOf(
      final ModelElementTransformer<?>... transformers) {
    final Map<Class<?>, ModelElementTransformer<?>> map = new HashMap<>(transformers.length * 2);
    for (final ModelElementTransformer<?> transformer : transformers) {
      map.put(transformer.getType(), transformer);
    }
    return Map.copyOf(map);
  }

  /**
   * 从 DMN XML 输入流读取模型并执行转换。
   *
   * @param inputStream DMN XML 输入流
   * @return 转换得到的决策需求图
   */
  public DmnDecisionRequirementsGraph transformDefinitions(final InputStream inputStream) {
    final DmnModelInstance dmnModelInstance = Dmn.readModelFromStream(inputStream);
    return transformDefinitions(dmnModelInstance);
  }

  /**
   * 从 DMN XML 字节流读取模型并执行转换。
   *
   * @param bytes DMN XML 字节流
   * @return 转换得到的决策需求图
   */
  public DmnDecisionRequirementsGraph transformDefinitions(final byte[] bytes) {
    final DmnModelInstance dmnModelInstance = Dmn.readModelFromBytes(bytes);
    return transformDefinitions(dmnModelInstance);
  }

  /**
   * 分五个阶段遍历模型完成转换，并返回构建出的决策需求图（每次调用独立创建上下文与访问器，线程安全且无内存泄漏）。
   *
   * @param modelInstance 已解析的 DMN 模型实例
   * @return 转换得到的决策需求图
   */
  public DmnDecisionRequirementsGraph transformDefinitions(final DmnModelInstance modelInstance) {
    final TransformContext context = new TransformContext();
    context.setExpressionLanguage(expressionLanguage);

    final ModelWalker walker = new ModelWalker(modelInstance);
    walker.walk(new TransformationVisitor(step1Handlers, context));
    walker.walk(new TransformationVisitor(step2Handlers, context));
    walker.walk(new TransformationVisitor(step3Handlers, context));
    walker.walk(new TransformationVisitor(step4Handlers, context));
    walker.walk(new TransformationVisitor(step5Handlers, context));
    walker.walk(new TransformationVisitor(step6Handlers, context));

    return context.getRequirementsGraph();
  }
}
