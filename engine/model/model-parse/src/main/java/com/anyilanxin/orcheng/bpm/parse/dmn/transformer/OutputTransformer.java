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

import static com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformHelper.getExpressionLanguage;
import static com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformHelper.parseOutputValues;
import static com.anyilanxin.orcheng.bpm.parse.dmn.type.TypeHelper.createTypeDefinition;

import com.anyilanxin.orcheng.bpm.model.dmn.instance.DefaultOutputEntry;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Output;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.OutputValues;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.ModelElementTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformContext;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.DmnTypeDefinition;
import java.util.List;

/**
 * 将 DMN Output（决策表输出列）转换为运行时 DmnDecisionTableOutput 元素：设置输出名称、typeRef 类型定义、{@code <outputValues>}
 * 列表/校验表达式与 {@code <defaultOutputEntry>}。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class OutputTransformer implements ModelElementTransformer<Output> {
  /** 返回本转换器处理的 DMN 模型元素类型。 */
  @Override
  public Class<Output> getType() {
    return Output.class;
  }

  /**
   * 转换决策表输出列并注册到上下文。
   *
   * @param element 待转换的 Output 模型元素
   * @param context 转换上下文
   */
  @Override
  public void transform(final Output element, final TransformContext context) {
    final DmnDecisionTableOutputImpl decisionTableOutput = new DmnDecisionTableOutputImpl();
    decisionTableOutput.setKey(element.getId());
    decisionTableOutput.setName(element.getLabel());
    decisionTableOutput.setOutputName(element.getName());
    final DmnTypeDefinition typeDef = createTypeDefinition(element.getTypeRef());
    decisionTableOutput.setTypeDefinition(typeDef);

    final OutputValues outputValues = element.getOutputValues();
    if (outputValues != null && outputValues.getText() != null) {
      final String rawText = outputValues.getText().getTextContent();
      final List<String> parsedValues = parseOutputValues(rawText);
      if (!parsedValues.isEmpty()) {
        decisionTableOutput.setOutputValues(parsedValues);
      }
      if (rawText != null && !rawText.isBlank()) {
        final DmnExpressionImpl allowedExpr = new DmnExpressionImpl();
        allowedExpr.setKey(outputValues.getId());
        allowedExpr.setExpressionLanguage(
            getExpressionLanguage(context, outputValues.getExpressionLanguage()));
        allowedExpr.setExpression(rawText.trim());
        allowedExpr.setTypeDefinition(typeDef);
        decisionTableOutput.setOutputValuesExpression(allowedExpr);
      }
    }

    final DefaultOutputEntry defaultOutputEntry = element.getDefaultOutputEntry();
    if (defaultOutputEntry != null
        && defaultOutputEntry.getText() != null
        && defaultOutputEntry.getText().getTextContent() != null
        && !defaultOutputEntry.getText().getTextContent().isBlank()) {
      final DmnExpressionImpl defaultExpr = new DmnExpressionImpl();
      defaultExpr.setKey(defaultOutputEntry.getId());
      defaultExpr.setExpressionLanguage(
          getExpressionLanguage(context, defaultOutputEntry.getExpressionLanguage()));
      defaultExpr.setExpression(defaultOutputEntry.getText().getTextContent().trim());
      defaultExpr.setTypeDefinition(typeDef);
      decisionTableOutput.setDefaultOutputEntry(defaultExpr);
    }

    context.addElement(element, decisionTableOutput);
  }
}
