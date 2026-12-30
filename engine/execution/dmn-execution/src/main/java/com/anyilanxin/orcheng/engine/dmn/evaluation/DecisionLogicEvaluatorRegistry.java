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
package com.anyilanxin.orcheng.engine.dmn.evaluation;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.DmnDecisionLogic;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisionliteral.DmnDecisionLiteralExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 决策逻辑求值器注册表（策略注册表）：统一按 {@link DmnDecisionLogic} 具体类型分派至对应求值器， 供 Decision 与 BKM（支持
 * LiteralExpression / DecisionTable 封装体）共同复用。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public final class DecisionLogicEvaluatorRegistry {
  private final Map<Class<? extends DmnDecisionLogic>, DmnDecisionEvaluation> evaluators;

  public DecisionLogicEvaluatorRegistry(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull,
      final int maxMatchedRules) {
    final Map<Class<? extends DmnDecisionLogic>, DmnDecisionEvaluation> map = new HashMap<>();
    map.put(
        DmnDecisionTableImpl.class,
        new DecisionTableEvaluation(
            feelEngine, policyHandlerRegistry, returnBlankTableOutputAsNull, maxMatchedRules));
    map.put(
        DmnDecisionLiteralExpressionImpl.class,
        new DecisionLiteralExpressionEvaluation(feelEngine));
    this.evaluators = Map.copyOf(map);
  }

  public DmnDecisionEvaluation getEvaluator(final DmnDecisionLogic decisionLogic) {
    Objects.requireNonNull(decisionLogic, "decisionLogic must not be null");
    final DmnDecisionEvaluation evaluator = evaluators.get(decisionLogic.getClass());
    if (evaluator == null) {
      throw DmnLogger.ENGINE_LOGGER.decisionLogicTypeNotSupported(decisionLogic);
    }
    return evaluator;
  }
}
