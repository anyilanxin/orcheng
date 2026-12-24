/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

package com.anyilanxin.orcheng.engine.dmn.evaluation;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableInputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableRuleImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.expression.ConstantScriptExpression;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResult;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultEntries;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultEntriesImpl;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultImpl;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.*;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionTableEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnEvaluatedDecisionRuleImpl;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnEvaluatedInputImpl;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnEvaluatedOutputImpl;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandler;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler.UniqueHitPolicyHandler;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.utils.Either;
import java.util.*;

public class DecisionTableEvaluation implements DmnDecisionEvaluation {

  protected final ScriptEngine feelEngine;
  private final boolean returnBlankTableOutputAsNull;
  private final DmnHitPolicyHandlerRegistry policyHandlerRegistry;

  public DecisionTableEvaluation(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull) {
    this.policyHandlerRegistry = policyHandlerRegistry;
    this.feelEngine = feelEngine;
    this.returnBlankTableOutputAsNull = returnBlankTableOutputAsNull;
  }

  @Override
  public DmnDecisionLogicEvaluationEvent evaluate(
      final DmnDecision decision, final ScriptContext scriptContext) {
    final DmnDecisionTableImpl decisionTable = (DmnDecisionTableImpl) decision.getDecisionLogic();
    final DmnHitPolicyHandler handler =
        policyHandlerRegistry.getHandler(decisionTable.getHitPolicy());
    if (handler == null) {
      throw DmnLogger.HIT_POLICY_LOGGER.unsupportedHitPolicy(decisionTable.getHitPolicy());
    }

    final DmnDecisionTableEvaluationEventImpl evaluationResult =
        new DmnDecisionTableEvaluationEventImpl();
    evaluationResult.setDecisionTable(decision);
    evaluationResult.setExecutedDecisionElements(calculateExecutedDecisionElements(decisionTable));

    evaluateDecisionTable(decisionTable, scriptContext, evaluationResult);
    // apply hit policy
    handler.apply(evaluationResult);
    return evaluationResult;
  }

  protected long calculateExecutedDecisionElements(final DmnDecisionTableImpl decisionTable) {
    return (long) (decisionTable.getInputs().size() + decisionTable.getOutputs().size())
        * decisionTable.getRules().size();
  }

  protected void evaluateDecisionTable(
      final DmnDecisionTableImpl decisionTable,
      final ScriptContext scriptContext,
      final DmnDecisionTableEvaluationEventImpl evaluationResult) {
    final List<DmnDecisionTableInputImpl> inputs = decisionTable.getInputs();
    final List<DmnDecisionTableRuleImpl> rules = decisionTable.getRules();
    final int inputSize = inputs.size();
    final HitPolicyType hitPolicy = decisionTable.getHitPolicy();

    if (hitPolicy == HitPolicyType.FIRST) {
      final DmnEvaluatedInput[] cachedInputs = new DmnEvaluatedInput[inputSize];
      final ScriptContext[] cachedContexts = new ScriptContext[inputSize];
      DmnDecisionTableRuleImpl firstMatchingRule = null;
      for (final DmnDecisionTableRuleImpl rule : rules) {
        boolean matches = true;
        for (int inputIdx = 0; inputIdx < inputSize; inputIdx++) {
          final DmnDecisionTableInputImpl input = inputs.get(inputIdx);
          if (cachedInputs[inputIdx] == null) {
            final DmnEvaluatedInput evaluatedInput = evaluateInput(input, scriptContext);
            cachedInputs[inputIdx] = evaluatedInput;
            evaluationResult.getInputs().add(evaluatedInput);
            cachedContexts[inputIdx] =
                getLocalVariableContext(input, evaluatedInput, scriptContext);
          }
          final DmnExpressionImpl condition = rule.getConditions().get(inputIdx);
          if (!isConditionApplicable(input, condition, cachedContexts[inputIdx])) {
            matches = false;
            break;
          }
        }
        if (matches) {
          firstMatchingRule = rule;
          break;
        }
      }
      setEvaluationOutput(
          decisionTable,
          firstMatchingRule != null
              ? Collections.singletonList(firstMatchingRule)
              : Collections.emptyList(),
          scriptContext,
          evaluationResult);
      return;
    }

    List<DmnDecisionTableRuleImpl> matchingRules = new ArrayList<>(rules);
    for (int inputIdx = 0; inputIdx < inputSize; inputIdx++) {
      if (matchingRules.isEmpty()) {
        break;
      }
      // evaluate input
      final DmnDecisionTableInputImpl input = inputs.get(inputIdx);
      final DmnEvaluatedInput evaluatedInput = evaluateInput(input, scriptContext);
      evaluationResult.getInputs().add(evaluatedInput);

      // compose local variable context with zero-copy 1-entry overlay
      final ScriptContext localVariableContext =
          getLocalVariableContext(input, evaluatedInput, scriptContext);

      // filter rules applicable with this input
      matchingRules =
          evaluateInputForAvailableRules(inputIdx, input, matchingRules, localVariableContext);
    }

    if (hitPolicy == HitPolicyType.UNIQUE && matchingRules.size() > 1) {
      final List<DmnEvaluatedDecisionRule> stubs = new ArrayList<>(matchingRules.size());
      for (final DmnDecisionTableRuleImpl rule : matchingRules) {
        stubs.add(new DmnEvaluatedDecisionRuleImpl(rule));
      }
      throw UniqueHitPolicyHandler.LOG.uniqueHitPolicyOnlyAllowsSingleMatchingRule(stubs);
    }

    setEvaluationOutput(decisionTable, matchingRules, scriptContext, evaluationResult);
  }

  protected DmnEvaluatedInput evaluateInput(
      final DmnDecisionTableInputImpl input, final ScriptContext scriptContext) {
    final DmnEvaluatedInputImpl evaluatedInput = new DmnEvaluatedInputImpl(input);

    final DmnExpressionImpl expression = input.getExpression();
    if (expression != null) {
      final Object value = evaluateInputExpression(expression, scriptContext);
      final TypedValue typedValue = expression.getTypeDefinition().transform(value);
      if (typedValue != null) {
        evaluatedInput.setValue(typedValue.getValue());
      } else {
        evaluatedInput.setValue(null);
      }
    } else {
      evaluatedInput.setValue(null);
    }

    return evaluatedInput;
  }

  protected List<DmnDecisionTableRuleImpl> evaluateInputForAvailableRules(
      final int conditionIdx,
      final DmnDecisionTableInputImpl input,
      final List<DmnDecisionTableRuleImpl> availableRules,
      final ScriptContext scriptContext) {
    final List<DmnDecisionTableRuleImpl> matchingRules = new ArrayList<DmnDecisionTableRuleImpl>();
    for (final DmnDecisionTableRuleImpl availableRule : availableRules) {
      final DmnExpressionImpl condition = availableRule.getConditions().get(conditionIdx);
      if (isConditionApplicable(input, condition, scriptContext)) {
        matchingRules.add(availableRule);
      }
    }
    return matchingRules;
  }

  protected boolean isConditionApplicable(
      final DmnDecisionTableInputImpl input,
      final DmnExpressionImpl condition,
      final ScriptContext scriptContext) {
    if (condition.getScriptExpression() == ConstantScriptExpression.TRUE) {
      return true;
    }
    final Either<String, Boolean> resultEither =
        condition.getScriptExpression().evaluateBoolean(scriptContext);
    if (resultEither.isLeft()) {
      throw new DmnEvaluationException(
          "Decision table condition evaluation failed: "
              + condition.getExpression()
              + ", reason: "
              + resultEither.getLeft());
    }
    return Boolean.TRUE.equals(resultEither.get());
  }

  protected void setEvaluationOutput(
      final DmnDecisionTableImpl decisionTable,
      final List<DmnDecisionTableRuleImpl> matchingRules,
      final ScriptContext scriptContext,
      final DmnDecisionTableEvaluationEventImpl evaluationResult) {
    if (matchingRules.isEmpty()) {
      evaluationResult.setMatchingRules(Collections.emptyList());
      return;
    }
    final List<DmnDecisionTableOutputImpl> decisionTableOutputs = decisionTable.getOutputs();
    final List<DmnEvaluatedDecisionRule> evaluatedDecisionRules =
        new ArrayList<>(matchingRules.size());
    for (final DmnDecisionTableRuleImpl matchingRule : matchingRules) {
      final DmnEvaluatedDecisionRule evaluatedRule =
          evaluateMatchingRule(decisionTableOutputs, matchingRule, scriptContext);
      evaluatedDecisionRules.add(evaluatedRule);
    }
    evaluationResult.setMatchingRules(evaluatedDecisionRules);
  }

  protected DmnEvaluatedDecisionRule evaluateMatchingRule(
      final List<DmnDecisionTableOutputImpl> decisionTableOutputs,
      final DmnDecisionTableRuleImpl matchingRule,
      final ScriptContext scriptContext) {
    final DmnEvaluatedDecisionRuleImpl evaluatedDecisionRule =
        new DmnEvaluatedDecisionRuleImpl(matchingRule);
    final Map<String, DmnEvaluatedOutput> outputEntries =
        evaluateOutputEntries(decisionTableOutputs, matchingRule, scriptContext);
    evaluatedDecisionRule.setOutputEntries(outputEntries);

    return evaluatedDecisionRule;
  }

  protected ScriptContext getLocalVariableContext(
      final DmnDecisionTableInputImpl input,
      final DmnEvaluatedInput evaluatedInput,
      final ScriptContext scriptContext) {
    final String inputVariableName = evaluatedInput.getInputVariable();
    final Map<String, Object> base =
        scriptContext != null && scriptContext.getVariable() != null
            ? scriptContext.getVariable()
            : Collections.emptyMap();
    if (inputVariableName == null) {
      return scriptContext != null ? scriptContext : () -> base;
    }
    final Object value =
        isNonEmptyExpression(input.getExpression()) ? evaluatedInput.getValue() : null;
    final Map<String, Object> overlay = new SingleOverlayMap(base, inputVariableName, value);
    return () -> overlay;
  }

  /** 零拷贝单键覆写视图：避免每列输入对整个上下文变量 Map 执行全量 HashMap 复制。 */
  private static final class SingleOverlayMap extends AbstractMap<String, Object> {
    private final Map<String, Object> base;
    private final String overlayKey;
    private final Object overlayValue;

    private SingleOverlayMap(
        final Map<String, Object> base, final String overlayKey, final Object overlayValue) {
      this.base = base;
      this.overlayKey = overlayKey;
      this.overlayValue = overlayValue;
    }

    @Override
    public Object get(final Object key) {
      return Objects.equals(overlayKey, key) ? overlayValue : base.get(key);
    }

    @Override
    public boolean containsKey(final Object key) {
      return Objects.equals(overlayKey, key) || base.containsKey(key);
    }

    @Override
    public int size() {
      return base.containsKey(overlayKey) ? base.size() : base.size() + 1;
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
      final Set<Entry<String, Object>> entries = new LinkedHashSet<>(size() * 2);
      boolean replaced = false;
      for (final Entry<String, Object> entry : base.entrySet()) {
        if (Objects.equals(overlayKey, entry.getKey())) {
          entries.add(new SimpleImmutableEntry<>(overlayKey, overlayValue));
          replaced = true;
        } else {
          entries.add(entry);
        }
      }
      if (!replaced) {
        entries.add(new SimpleImmutableEntry<>(overlayKey, overlayValue));
      }
      return Collections.unmodifiableSet(entries);
    }
  }

  protected boolean isNonEmptyExpression(final DmnExpressionImpl expression) {
    return expression != null
        && expression.getExpression() != null
        && !expression.getExpression().trim().isEmpty();
  }

  protected Object evaluateInputExpression(
      final DmnExpressionImpl expression, final ScriptContext scriptContext) {
    final Either<String, Object> objectEither =
        expression.getScriptExpression().evaluateObject(scriptContext);
    if (objectEither.isLeft()) {
      throw new DmnEvaluationException(
          "Decision table input expression evaluation failed: "
              + expression.getExpression()
              + ", reason: "
              + objectEither.getLeft());
    }
    return objectEither.get();
  }

  protected Map<String, DmnEvaluatedOutput> evaluateOutputEntries(
      final List<DmnDecisionTableOutputImpl> decisionTableOutputs,
      final DmnDecisionTableRuleImpl matchingRule,
      final ScriptContext scriptContext) {
    final Map<String, DmnEvaluatedOutput> outputEntries = new LinkedHashMap<>();

    for (int outputIdx = 0; outputIdx < decisionTableOutputs.size(); outputIdx++) {
      final DmnExpressionImpl conclusion = matchingRule.getConclusions().get(outputIdx);

      final boolean isNonEmptyExpression = isNonEmptyExpression(conclusion);
      if (returnBlankTableOutputAsNull || isNonEmptyExpression) {
        final DmnDecisionTableOutputImpl decisionTableOutput = decisionTableOutputs.get(outputIdx);
        final Object value =
            isNonEmptyExpression ? evaluateOutputEntry(conclusion, scriptContext) : null;
        // transform to output type
        final TypedValue typedValue = decisionTableOutput.getTypeDefinition().transform(value);

        // set on result
        final DmnEvaluatedOutputImpl evaluatedOutput =
            new DmnEvaluatedOutputImpl(decisionTableOutput, typedValue);
        outputEntries.put(decisionTableOutput.getOutputName(), evaluatedOutput);
      }
    }

    return outputEntries;
  }

  protected Object evaluateOutputEntry(
      final DmnExpressionImpl conclusion, final ScriptContext scriptContext) {
    final Either<String, Object> objectEither =
        conclusion.getScriptExpression().evaluateObject(scriptContext);
    if (objectEither.isLeft()) {
      throw new DmnEvaluationException(
          "Decision table output entry evaluation failed: "
              + conclusion.getExpression()
              + ", reason: "
              + objectEither.getLeft());
    }
    return objectEither.get();
  }

  @Override
  public DmnDecisionResult generateDecisionResult(final DmnDecisionLogicEvaluationEvent event) {
    final DmnDecisionTableEvaluationEvent evaluationResult =
        (DmnDecisionTableEvaluationEvent) event;

    final List<DmnDecisionResultEntries> ruleResults = new ArrayList<DmnDecisionResultEntries>();

    if (evaluationResult.getCollectResultName() != null
        || evaluationResult.getCollectResultValue() != null) {
      final DmnDecisionResultEntriesImpl ruleResult = new DmnDecisionResultEntriesImpl();
      ruleResult.putValue(
          evaluationResult.getCollectResultName(), evaluationResult.getCollectResultValue());
      ruleResults.add(ruleResult);
    } else {
      for (final DmnEvaluatedDecisionRule evaluatedRule : evaluationResult.getMatchingRules()) {
        final DmnDecisionResultEntriesImpl ruleResult = new DmnDecisionResultEntriesImpl();
        for (final DmnEvaluatedOutput evaluatedOutput : evaluatedRule.getOutputEntries().values()) {
          ruleResult.putValue(evaluatedOutput.getOutputName(), evaluatedOutput.getValue());
        }
        ruleResults.add(ruleResult);
      }
    }

    return new DmnDecisionResultImpl(ruleResults);
  }
}
