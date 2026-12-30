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

package com.anyilanxin.orcheng.engine.dmn;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.engine.dmn.evaluation.DefaultDmnDecisionEvaluationContext;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Map;
import java.util.Objects;

public class DefaultDmnEngine implements DmnEngine {
  private static final String METRIC_EVALUATIONS = "dmn.decision.evaluations";
  private static final String METRIC_DURATION = "dmn.decision.evaluation.duration";

  final DefaultDmnDecisionEvaluationContext decisionContext;
  final MeterRegistry meterRegistry;

  public DefaultDmnEngine(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final MeterRegistry meterRegistry,
      final boolean returnBlankTableOutputAsNull) {
    this(
        feelEngine,
        policyHandlerRegistry,
        meterRegistry,
        returnBlankTableOutputAsNull,
        DmnEngineFactory.DEFAULT_MAX_DRG_DEPTH,
        DmnEngineFactory.DEFAULT_MAX_EVALUATED_DECISIONS,
        DmnEngineFactory.DEFAULT_MAX_MATCHED_RULES,
        DmnEngineFactory.DEFAULT_MAX_TRACED_RULES);
  }

  public DefaultDmnEngine(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final MeterRegistry meterRegistry,
      final boolean returnBlankTableOutputAsNull,
      final int maxDrgDepth,
      final int maxEvaluatedDecisions,
      final int maxMatchedRules,
      final int maxTracedRules) {
    decisionContext =
        new DefaultDmnDecisionEvaluationContext(
            feelEngine,
            policyHandlerRegistry,
            returnBlankTableOutputAsNull,
            maxDrgDepth,
            maxEvaluatedDecisions,
            maxMatchedRules,
            maxTracedRules);
    this.meterRegistry = Objects.requireNonNullElseGet(meterRegistry, SimpleMeterRegistry::new);
  }

  @Override
  public DmnDecisionResult evaluateDecision(
      final DmnDecisionRequirementsGraph requirementsGraph,
      final String decisionId,
      final ScriptContext scriptContext) {
    final Map<String, Object> variables =
        scriptContext != null ? scriptContext.getVariable() : null;
    return evaluateDecisionWithTrace(requirementsGraph, decisionId, variables).result();
  }

  @Override
  public DmnEvaluationOutcome evaluateDecisionWithTrace(
      final DmnDecision decision, final Map<String, Object> variables) {
    final String key =
        decision != null && decision.getKey() != null ? decision.getKey() : "unknown";
    return recordMetrics(key, () -> decisionContext.evaluateDecisionWithTrace(decision, variables));
  }

  @Override
  public DmnEvaluationOutcome evaluateDecisionWithTrace(
      final DmnDecisionRequirementsGraph requirementsGraph,
      final String decisionKey,
      final Map<String, Object> variables) {
    final String key = decisionKey != null ? decisionKey : "unknown";
    return recordMetrics(
        key,
        () -> decisionContext.evaluateDecisionWithTrace(requirementsGraph, decisionKey, variables));
  }

  private DmnEvaluationOutcome recordMetrics(
      final String decisionKey, final java.util.function.Supplier<DmnEvaluationOutcome> action) {
    final Timer.Sample sample = Timer.start(meterRegistry);
    String outcome = "success";
    try {
      return action.get();
    } catch (final RuntimeException e) {
      outcome = "failure";
      throw e;
    } finally {
      meterRegistry
          .counter(METRIC_EVALUATIONS, "decisionKey", decisionKey, "result", outcome)
          .increment();
      sample.stop(
          Timer.builder(METRIC_DURATION)
              .tag("decisionKey", decisionKey)
              .tag("result", outcome)
              .register(meterRegistry));
    }
  }
}
