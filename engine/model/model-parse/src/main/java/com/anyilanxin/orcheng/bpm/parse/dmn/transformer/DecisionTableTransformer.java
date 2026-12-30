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

import static com.anyilanxin.orcheng.bpm.parse.dmn.TransformUtil.isNonEmptyExpression;
import static com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType.getHitPolicyType;
import static com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformHelper.resolveLanguage;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.model.dmn.HitPolicy;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.DecisionTable;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Input;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Output;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Rule;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableInputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableRuleImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.expression.ConstantScriptExpression;
import com.anyilanxin.orcheng.bpm.parse.dmn.expression.DefaultSimpleUnaryTestsTransform;
import com.anyilanxin.orcheng.bpm.parse.dmn.expression.SimpleUnaryTestsTransform;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.ModelElementTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformContext;
import com.anyilanxin.orcheng.bpm.parse.exception.DmnParseException;
import com.anyilanxin.orcheng.engine.script.Language;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import java.util.List;

/**
 * 将 DMN DecisionTable（决策表）转换为运行时 DmnDecisionTable 元素：装配输入/输出列与规则行，并把每个条件单元格的 FEEL
 * 简单一元测试与输出单元格表达式编译为可执行脚本表达式。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DecisionTableTransformer implements ModelElementTransformer<DecisionTable> {
  /** 简单一元测试（Simple Unary Tests）到脚本表达式的转换器 */
  private static final SimpleUnaryTestsTransform unaryTestsTransform =
      new DefaultSimpleUnaryTestsTransform();

  /** 返回本转换器处理的 DMN 模型元素类型。 */
  @Override
  public Class<DecisionTable> getType() {
    return DecisionTable.class;
  }

  /**
   * 转换决策表：装配已转换的输入/输出列与规则行，并编译全部单元格表达式。
   *
   * <p>命中策略缺省为 UNIQUE，并结合聚合器换算为运行时命中策略；条件表达式经简单一元测试转换后编译，空条件或 "-" 编译为常量恒真、空输出编译为常量 null。
   *
   * @param element 待转换的 DecisionTable 模型元素
   * @param context 转换上下文
   */
  @Override
  public void transform(final DecisionTable element, final TransformContext context) {
    final DmnDecisionTableImpl decisionTable = new DmnDecisionTableImpl();
    decisionTable.setKey(element.getId());
    final HitPolicy hitPolicy =
        element.getHitPolicy() == null ? HitPolicy.UNIQUE : element.getHitPolicy();
    final BuiltinAggregator aggregation = element.getAggregation();
    decisionTable.setHitPolicy(getHitPolicyType(hitPolicy, aggregation));
    for (final Input input : element.getInputs()) {
      final DmnDecisionTableInputImpl dmnInput = context.getElement(input);
      if (dmnInput == null) {
        throw new DmnParseException(
            "DecisionTable '"
                + element.getId()
                + "' input '"
                + input.getId()
                + "' was not transformed");
      }
      decisionTable.getInputs().add(dmnInput);
    }

    for (final Output output : element.getOutputs()) {
      final DmnDecisionTableOutputImpl dmnOutput = context.getElement(output);
      if (dmnOutput == null) {
        throw new DmnParseException(
            "DecisionTable '"
                + element.getId()
                + "' output '"
                + output.getId()
                + "' was not transformed");
      }
      decisionTable.getOutputs().add(dmnOutput);
    }

    for (final Rule rule : element.getRules()) {
      final DmnDecisionTableRuleImpl dmnRule = context.getElement(rule);
      if (dmnRule == null) {
        throw new DmnParseException(
            "DecisionTable '"
                + element.getId()
                + "' rule '"
                + rule.getId()
                + "' was not transformed");
      }
      decisionTable.getRules().add(dmnRule);
    }

    final ScriptEngine expressionLanguage = context.getExpressionLanguage();
    final List<DmnDecisionTableInputImpl> inputs = decisionTable.getInputs();
    final List<DmnDecisionTableOutputImpl> outputs = decisionTable.getOutputs();
    final List<DmnDecisionTableRuleImpl> rules = decisionTable.getRules();

    // 校验每条规则的条件数/结论数与输入/输出列数一致
    for (final DmnDecisionTableRuleImpl rule : rules) {
      if (rule.getConditions().size() != inputs.size()) {
        throw new DmnParseException(
            "DecisionTable '"
                + element.getId()
                + "' rule '"
                + rule.getKey()
                + "' has "
                + rule.getConditions().size()
                + " input entries, expected "
                + inputs.size());
      }
      if (rule.getConclusions().size() != outputs.size()) {
        throw new DmnParseException(
            "DecisionTable '"
                + element.getId()
                + "' rule '"
                + rule.getKey()
                + "' has "
                + rule.getConclusions().size()
                + " output entries, expected "
                + outputs.size());
      }
    }

    // 解析条件表达式：每条规则的第 i 个条件对应第 i 个输入（空表达式或 "-" 即恒真常量）
    for (int i = 0; i < inputs.size(); i++) {
      final DmnDecisionTableInputImpl input = inputs.get(i);
      for (final DmnDecisionTableRuleImpl rule : rules) {
        final DmnExpressionImpl conditionExpression = rule.getConditions().get(i);
        if (isNonEmptyExpression(conditionExpression)
            && !"-".equals(conditionExpression.getExpression().trim())) {
          final Language language = resolveLanguage(conditionExpression.getExpressionLanguage());
          final String expression =
              language == Language.DEFAULT || language == Language.QL_EXPRESS
                  ? unaryTestsTransform.transformSimpleUnaryTests(conditionExpression, input)
                  : conditionExpression.getExpression();
          if ("true".equals(expression)) {
            conditionExpression.setScriptExpression(ConstantScriptExpression.TRUE);
          } else {
            final ScriptExpression scriptExpression =
                expressionLanguage.parse("=" + expression, language);
            if (!scriptExpression.isValid()) {
              throw new DmnParseException(
                  "Failed to parse DMN decision table condition: "
                      + expression
                      + ", reason: "
                      + scriptExpression.getFailureMessage());
            }
            conditionExpression.setScriptExpression(scriptExpression);
          }
        } else {
          conditionExpression.setScriptExpression(ConstantScriptExpression.TRUE);
        }
      }
    }

    // 编译 <inputValues> 一元测试（供运行期严格校验 A4）
    for (final DmnDecisionTableInputImpl input : inputs) {
      final DmnExpressionImpl allowedExpr = input.getInputValues();
      if (isNonEmptyExpression(allowedExpr)) {
        final Language language = resolveLanguage(allowedExpr.getExpressionLanguage());
        final String expr =
            language == Language.DEFAULT || language == Language.QL_EXPRESS
                ? unaryTestsTransform.transformSimpleUnaryTests(allowedExpr, input)
                : allowedExpr.getExpression();
        if ("true".equals(expr)) {
          allowedExpr.setScriptExpression(ConstantScriptExpression.TRUE);
        } else {
          final ScriptExpression compiled = expressionLanguage.parse("=" + expr, language);
          if (!compiled.isValid()) {
            throw new DmnParseException(
                "Failed to parse DMN inputValues '"
                    + allowedExpr.getExpression()
                    + "' on input '"
                    + input.getKey()
                    + "': "
                    + compiled.getFailureMessage());
          }
          allowedExpr.setScriptExpression(compiled);
        }
      }
    }

    // 编译 <outputValues> 一元测试（以 cellInput 绑定输出值，供运行期严格校验 A4）
    // 与 <defaultOutputEntry>（DMN 1.6 §8.2.12）
    for (final DmnDecisionTableOutputImpl output : outputs) {
      final DmnExpressionImpl allowedOutputExpr = output.getOutputValuesExpression();
      if (isNonEmptyExpression(allowedOutputExpr)) {
        final Language language = resolveLanguage(allowedOutputExpr.getExpressionLanguage());
        final DmnDecisionTableInputImpl syntheticOutputSlot = new DmnDecisionTableInputImpl();
        syntheticOutputSlot.setKey(output.getKey());
        syntheticOutputSlot.setInputVariable(DmnDecisionTableInputImpl.DEFAULT_INPUT_VARIABLE_NAME);
        final DmnExpressionImpl outputTypeHolder = new DmnExpressionImpl();
        outputTypeHolder.setTypeDefinition(output.getTypeDefinition());
        syntheticOutputSlot.setExpression(outputTypeHolder);
        final String expr =
            language == Language.DEFAULT || language == Language.QL_EXPRESS
                ? unaryTestsTransform.transformSimpleUnaryTests(
                    allowedOutputExpr, syntheticOutputSlot)
                : allowedOutputExpr.getExpression();
        if ("true".equals(expr)) {
          allowedOutputExpr.setScriptExpression(ConstantScriptExpression.TRUE);
        } else {
          final ScriptExpression compiled = expressionLanguage.parse("=" + expr, language);
          if (!compiled.isValid()) {
            throw new DmnParseException(
                "Failed to parse DMN outputValues '"
                    + allowedOutputExpr.getExpression()
                    + "' on output '"
                    + output.getKey()
                    + "': "
                    + compiled.getFailureMessage());
          }
          allowedOutputExpr.setScriptExpression(compiled);
        }
      }
      final DmnExpressionImpl defaultEntry = output.getDefaultOutputEntry();
      if (isNonEmptyExpression(defaultEntry)) {
        final Language language = resolveLanguage(defaultEntry.getExpressionLanguage());
        final ScriptExpression compiled =
            expressionLanguage.parse("=" + defaultEntry.getExpression(), language);
        if (!compiled.isValid()) {
          throw new DmnParseException(
              "Failed to parse DMN defaultOutputEntry '"
                  + defaultEntry.getExpression()
                  + "' on output '"
                  + output.getKey()
                  + "': "
                  + compiled.getFailureMessage());
        }
        defaultEntry.setScriptExpression(compiled);
      }
    }

    // 解析输出表达式：按输出自身的位置遍历（输出数量与输入数量无对应关系，如 0 输入 1 输出的常量表）
    for (final DmnDecisionTableRuleImpl rule : rules) {
      for (final DmnExpressionImpl conclusionExpression : rule.getConclusions()) {
        if (isNonEmptyExpression(conclusionExpression)) {
          final Language language = resolveLanguage(conclusionExpression.getExpressionLanguage());
          final ScriptExpression scriptExpression =
              expressionLanguage.parse("=" + conclusionExpression.getExpression(), language);
          if (!scriptExpression.isValid()) {
            throw new DmnParseException(
                "Failed to parse DMN decision table conclusion: "
                    + conclusionExpression.getExpression()
                    + ", reason: "
                    + scriptExpression.getFailureMessage());
          }
          conclusionExpression.setScriptExpression(scriptExpression);
        } else {
          conclusionExpression.setScriptExpression(ConstantScriptExpression.NULL);
        }
      }
    }
    context.addElement(element, decisionTable);
  }
}
