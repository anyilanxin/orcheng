/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.anyilanxin.orcheng.engine.dmn;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import java.util.Map;

/**
 * A DMN engine which can evaluate decisions and produce bounded evaluation traces.
 *
 * <p>A new DMN engine can be built via {@link DmnEngineFactory#build()}.
 */
public interface DmnEngine {
  /**
   * Evaluates a decision inside a DRG.
   *
   * @param requirementsGraph the {@link DmnDecisionRequirementsGraph}
   * @param decisionId decision key
   * @param scriptContext the {@link ScriptContext} available during evaluation
   * @return the {@link DmnDecisionResult} of this evaluation
   */
  DmnDecisionResult evaluateDecision(
      DmnDecisionRequirementsGraph requirementsGraph,
      String decisionId,
      ScriptContext scriptContext);

  /** Evaluates a standalone decision and returns the normalized result and bounded trace. */
  DmnEvaluationOutcome evaluateDecisionWithTrace(
      DmnDecision decision, Map<String, Object> variables);

  /** Evaluates a decision inside a DRG and returns the normalized result and bounded trace. */
  DmnEvaluationOutcome evaluateDecisionWithTrace(
      DmnDecisionRequirementsGraph requirementsGraph,
      String decisionKey,
      Map<String, Object> variables);
}
