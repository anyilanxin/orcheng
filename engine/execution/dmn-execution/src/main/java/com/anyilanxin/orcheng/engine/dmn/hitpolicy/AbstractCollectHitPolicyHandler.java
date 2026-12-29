/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

package com.anyilanxin.orcheng.engine.dmn.hitpolicy;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionTableEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionTableEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler.DmnHitPolicyLogger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * COLLECT 聚合命中策略抽象基类（模板方法）：统一单输出收集与结果名解析，数值聚合由 {@link AbstractNumericCollectHitPolicyHandler}
 * 承担，计数策略直接继承本类，消除 LSP 违例与无用占位方法。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public abstract class AbstractCollectHitPolicyHandler implements DmnHitPolicyHandler {

  public static final DmnHitPolicyLogger LOG = DmnLogger.HIT_POLICY_LOGGER;

  protected abstract BuiltinAggregator getAggregator();

  protected abstract TypedValue aggregateValues(List<TypedValue> values);

  @Override
  public DmnDecisionTableEvaluationEvent apply(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final String resultName = getResultName(decisionTableEvaluationEvent);
    final List<TypedValue> values = collectSingleValues(decisionTableEvaluationEvent);
    final TypedValue resultValue = aggregateValues(values);

    final DmnDecisionTableEvaluationEventImpl evaluationEvent =
        (DmnDecisionTableEvaluationEventImpl) decisionTableEvaluationEvent;
    evaluationEvent.setCollectResultName(resultName);
    evaluationEvent.setCollectResultValue(resultValue);
    return evaluationEvent;
  }

  protected String getResultName(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    for (final DmnEvaluatedDecisionRule matchingRule :
        decisionTableEvaluationEvent.getMatchingRules()) {
      final Map<String, DmnEvaluatedOutput> outputEntries = matchingRule.getOutputEntries();
      if (!outputEntries.isEmpty()) {
        return outputEntries.values().iterator().next().getOutputName();
      }
    }
    final DmnDecision decision = decisionTableEvaluationEvent.getDecision();
    if (decision != null && decision.isDecisionTable()) {
      final DmnDecisionTableImpl decisionTable = (DmnDecisionTableImpl) decision.getDecisionLogic();
      if (decisionTable.getOutputs().size() == 1) {
        return decisionTable.getOutputs().getFirst().getOutputName();
      }
    }
    return null;
  }

  protected List<TypedValue> collectSingleValues(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final List<TypedValue> values = new ArrayList<>();
    for (final DmnEvaluatedDecisionRule matchingRule :
        decisionTableEvaluationEvent.getMatchingRules()) {
      final Map<String, DmnEvaluatedOutput> outputEntries = matchingRule.getOutputEntries();
      if (outputEntries.size() > 1) {
        throw LOG.aggregationNotApplicableOnCompoundOutput(getAggregator(), outputEntries);
      } else if (outputEntries.size() == 1) {
        values.add(outputEntries.values().iterator().next().getValue());
      }
    }
    return values;
  }
}
