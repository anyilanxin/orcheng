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
package com.anyilanxin.orcheng.bpm.parse.dmn.transformer;

import com.anyilanxin.orcheng.bpm.model.dmn.instance.*;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraphImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnVariableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.DmnDecisionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisionliteral.DmnDecisionLiteralExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.ModelElementTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformContext;
import com.anyilanxin.orcheng.bpm.parse.exception.DmnParseException;

/**
 * 将 DMN Decision（决策）转换为运行时 DmnDecision 元素：按决策逻辑类型装配 DecisionTable 或 LiteralExpression
 * 决策逻辑，并注册到决策需求图。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DecisionTransformer implements ModelElementTransformer<Decision> {
  /** 返回本转换器处理的 DMN 模型元素类型。 */
  @Override
  public Class<Decision> getType() {
    return Decision.class;
  }

  /**
   * 转换决策并注册到决策需求图。
   *
   * <p>决策逻辑为 DecisionTable 时直接引用已转换的决策表；为 LiteralExpression 时组装引用 Variable 与表达式的决策字面表达式。
   *
   * @param element 待转换的 Decision 模型元素
   * @param context 转换上下文
   * @throws DmnParseException 决策逻辑为字面表达式但缺少 Variable 时抛出
   */
  @Override
  public void transform(final Decision element, final TransformContext context) {
    final DmnDecisionImpl decisionEntity = new DmnDecisionImpl();
    decisionEntity.setKey(element.getId());
    decisionEntity.setName(element.getName());
    decisionEntity.setVersionTag(element.getVersionTag());
    final String ttlText = element.getOrchengHistoryTimeToLiveString();
    if (ttlText != null && !ttlText.isBlank()) {
      try {
        decisionEntity.setHistoryTimeToLive(Integer.parseInt(ttlText.trim()));
      } catch (final NumberFormatException e) {
        throw new DmnParseException(
            "Invalid orcheng:historyTimeToLive on decision '" + element.getId() + "': " + ttlText,
            e);
      }
    }
    final Variable declaredVariable = element.getVariable();
    if (declaredVariable != null && declaredVariable.getName() != null) {
      decisionEntity.setVariableName(declaredVariable.getName());
    }
    context.addElement(element, decisionEntity);
    final Expression expression = element.getExpression();
    boolean have = false;
    if (expression instanceof final DecisionTable decisionTable) {
      final DmnDecisionTableImpl dmnDecisionTable = context.getElement(decisionTable);
      decisionEntity.setDecisionLogic(dmnDecisionTable);
      have = true;
    } else if (expression instanceof final LiteralExpression literalExpression) {
      final DmnDecisionLiteralExpressionImpl dmnDecisionLiteralExpression =
          new DmnDecisionLiteralExpressionImpl();
      if (declaredVariable == null) {
        throw new DmnParseException(
            "Variable of decision '" + element.getId() + "' literal expression is null");
      }
      final DmnVariableImpl dmnVariable = context.getElement(declaredVariable);
      if (dmnVariable != null) {
        dmnDecisionLiteralExpression.setVariable(dmnVariable);
      }
      final DmnExpressionImpl dmnExpression = context.getElement(literalExpression);
      if (dmnExpression != null) {
        dmnDecisionLiteralExpression.setExpression(dmnExpression);
      }
      decisionEntity.setDecisionLogic(dmnDecisionLiteralExpression);
      have = true;
    }

    final DmnDecisionRequirementsGraphImpl requirementsGraph = context.getRequirementsGraph();
    if (have) {
      requirementsGraph.addDecision(decisionEntity);
      context.addDecision(decisionEntity);
    }
  }
}
