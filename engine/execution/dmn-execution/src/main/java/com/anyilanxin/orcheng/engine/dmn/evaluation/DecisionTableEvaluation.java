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
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResult;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultEntries;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultEntriesImpl;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResultImpl;
import com.anyilanxin.orcheng.engine.dmn.DmnEngineFactory;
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

  public static final String DEFAULT_OUTPUT_RULE_ID = "defaultOutputEntry";

  protected final ScriptEngine feelEngine;
  private final boolean returnBlankTableOutputAsNull;
  private final DmnHitPolicyHandlerRegistry policyHandlerRegistry;
  private final int maxMatchedRules;

  public DecisionTableEvaluation(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull) {
    this(
        feelEngine,
        policyHandlerRegistry,
        returnBlankTableOutputAsNull,
        DmnEngineFactory.DEFAULT_MAX_MATCHED_RULES);
  }

  public DecisionTableEvaluation(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull,
      final int maxMatchedRules) {
    this.policyHandlerRegistry = policyHandlerRegistry;
    this.feelEngine = feelEngine;
    this.returnBlankTableOutputAsNull = returnBlankTableOutputAsNull;
    this.maxMatchedRules = maxMatchedRules;
  }

  @Override
  public DmnDecisionLogicEvaluationEvent evaluate(
      final DmnDecision decision, final ScriptContext scriptContext) {
    final DmnDecisionTableImpl decisionTable = (DmnDecisionTableImpl) decision.getDecisionLogic();
    final DmnDecisionTableEvaluationEventImpl evaluationResult =
        evaluateTable(decision.getKey(), decisionTable, scriptContext);
    evaluationResult.setDecisionTable(decision);
    final DmnHitPolicyHandler handler =
        policyHandlerRegistry.getHandler(decisionTable.getHitPolicy());
    if (handler == null) {
      throw DmnLogger.HIT_POLICY_LOGGER.unsupportedHitPolicy(decisionTable.getHitPolicy());
    }
    handler.apply(evaluationResult);
    return evaluationResult;
  }

  /** 供 BKM 封装决策表复用（无需包装为虚拟 DmnDecision）。 */
  public DmnDecisionTableEvaluationEvent evaluateTableStandalone(
      final String ownerKey,
      final DmnDecisionTableImpl decisionTable,
      final ScriptContext scriptContext) {
    final DmnDecisionTableEvaluationEventImpl evaluationResult =
        evaluateTable(ownerKey, decisionTable, scriptContext);
    final DmnHitPolicyHandler handler =
        policyHandlerRegistry.getHandler(decisionTable.getHitPolicy());
    if (handler == null) {
      throw DmnLogger.HIT_POLICY_LOGGER.unsupportedHitPolicy(decisionTable.getHitPolicy());
    }
    handler.apply(evaluationResult);
    return evaluationResult;
  }

  private DmnDecisionTableEvaluationEventImpl evaluateTable(
      final String ownerKey,
      final DmnDecisionTableImpl decisionTable,
      final ScriptContext scriptContext) {
    final DmnDecisionTableEvaluationEventImpl evaluationResult =
        new DmnDecisionTableEvaluationEventImpl();
    evaluationResult.setDecisionTableLogic(decisionTable);
    evaluationResult.setExecutedDecisionElements(calculateExecutedDecisionElements(decisionTable));
    evaluateDecisionTable(ownerKey, decisionTable, scriptContext, evaluationResult);
    return evaluationResult;
  }

  protected long calculateExecutedDecisionElements(final DmnDecisionTableImpl decisionTable) {
    return (long) (decisionTable.getInputs().size() + decisionTable.getOutputs().size())
        * decisionTable.getRules().size();
  }

  protected void evaluateDecisionTable(
      final String ownerKey,
      final DmnDecisionTableImpl decisionTable,
      final ScriptContext scriptContext,
      final DmnDecisionTableEvaluationEventImpl evaluationResult) {
    final List<DmnDecisionTableInputImpl> inputs = decisionTable.getInputs();
    final List<DmnDecisionTableRuleImpl> rules = decisionTable.getRules();
    final int inputSize = inputs.size();
    final HitPolicyType hitPolicy = decisionTable.getHitPolicy();

    // 记录规则在表内的原始 0-based 行号供跟踪
    final Map<DmnDecisionTableRuleImpl, Integer> ruleIndices = new IdentityHashMap<>(rules.size());
    for (int i = 0; i < rules.size(); i++) {
      ruleIndices.put(rules.get(i), i);
    }

    if (hitPolicy == HitPolicyType.FIRST) {
      final DmnEvaluatedInput[] cachedInputs = new DmnEvaluatedInput[inputSize];
      final ScriptContext[] cachedContexts = new ScriptContext[inputSize];
      DmnDecisionTableRuleImpl firstMatchingRule = null;
      for (final DmnDecisionTableRuleImpl rule : rules) {
        boolean matches = true;
        for (int inputIdx = 0; inputIdx < inputSize; inputIdx++) {
          final DmnDecisionTableInputImpl input = inputs.get(inputIdx);
          if (cachedInputs[inputIdx] == null) {
            final DmnEvaluatedInput evaluatedInput = evaluateInput(ownerKey, input, scriptContext);
            cachedInputs[inputIdx] = evaluatedInput;
            evaluationResult.getInputs().add(evaluatedInput);
            cachedContexts[inputIdx] =
                getLocalVariableContext(input, evaluatedInput, scriptContext);
          }
          final DmnExpressionImpl condition = rule.getConditions().get(inputIdx);
          if (!isConditionApplicable(ownerKey, input, condition, cachedContexts[inputIdx])) {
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
          ownerKey,
          decisionTable,
          firstMatchingRule != null
              ? Collections.singletonList(firstMatchingRule)
              : Collections.emptyList(),
          ruleIndices,
          scriptContext,
          evaluationResult);
      return;
    }

    List<DmnDecisionTableRuleImpl> matchingRules = new ArrayList<>(rules);
    for (int inputIdx = 0; inputIdx < inputSize; inputIdx++) {
      if (matchingRules.isEmpty()) {
        break;
      }
      final DmnDecisionTableInputImpl input = inputs.get(inputIdx);
      final DmnEvaluatedInput evaluatedInput = evaluateInput(ownerKey, input, scriptContext);
      evaluationResult.getInputs().add(evaluatedInput);

      final ScriptContext localVariableContext =
          getLocalVariableContext(input, evaluatedInput, scriptContext);
      matchingRules =
          evaluateInputForAvailableRules(
              ownerKey, inputIdx, input, matchingRules, localVariableContext);
    }

    if (matchingRules.size() > maxMatchedRules) {
      throw new DmnEvaluationException(
          ownerKey,
          "Decision '"
              + ownerKey
              + "' matched "
              + matchingRules.size()
              + " rules, exceeding maxMatchedRules="
              + maxMatchedRules);
    }

    if (hitPolicy == HitPolicyType.UNIQUE && matchingRules.size() > 1) {
      final List<DmnEvaluatedDecisionRule> stubs = new ArrayList<>(matchingRules.size());
      for (final DmnDecisionTableRuleImpl rule : matchingRules) {
        stubs.add(new DmnEvaluatedDecisionRuleImpl(rule, ruleIndices.getOrDefault(rule, -1)));
      }
      throw UniqueHitPolicyHandler.LOG.uniqueHitPolicyOnlyAllowsSingleMatchingRule(stubs);
    }

    setEvaluationOutput(
        ownerKey, decisionTable, matchingRules, ruleIndices, scriptContext, evaluationResult);
  }

  protected DmnEvaluatedInput evaluateInput(
      final String ownerKey,
      final DmnDecisionTableInputImpl input,
      final ScriptContext scriptContext) {
    final DmnEvaluatedInputImpl evaluatedInput = new DmnEvaluatedInputImpl(input);

    final DmnExpressionImpl expression = input.getExpression();
    if (expression != null) {
      final Object value = evaluateInputExpression(ownerKey, expression, scriptContext);
      final TypedValue typedValue = expression.getTypeDefinition().transform(value);
      evaluatedInput.setValue(typedValue != null ? typedValue.getValue() : null);
    } else {
      evaluatedInput.setValue(null);
    }

    // A4 严格校验 <inputValues>（违规一律抛 DmnEvaluationException，无静默兜底）
    validateInputValues(ownerKey, input, evaluatedInput.getValue(), scriptContext);
    return evaluatedInput;
  }

  private void validateInputValues(
      final String ownerKey,
      final DmnDecisionTableInputImpl input,
      final Object inputValue,
      final ScriptContext baseContext) {
    final DmnExpressionImpl allowedExpr = input.getInputValues();
    if (allowedExpr == null || allowedExpr.getScriptExpression() == null) {
      return;
    }
    if (allowedExpr.getScriptExpression() == ConstantScriptExpression.TRUE) {
      return;
    }
    final Map<String, Object> base =
        baseContext != null && baseContext.getVariable() != null
            ? baseContext.getVariable()
            : Collections.emptyMap();
    final Map<String, Object> overlay =
        new SingleOverlayMap(base, input.getInputVariable(), inputValue);
    final Either<String, Boolean> result =
        allowedExpr.getScriptExpression().evaluateBoolean(() -> overlay);
    if (result.isLeft()) {
      throw new DmnEvaluationException(
          ownerKey,
          "Failed to validate inputValues '"
              + allowedExpr.getExpression()
              + "' for input '"
              + input.getKey()
              + "' on decision '"
              + ownerKey
              + "': "
              + result.getLeft());
    }
    if (!Boolean.TRUE.equals(result.get())) {
      throw new DmnEvaluationException(
          ownerKey,
          "Input '"
              + input.getKey()
              + "' value '"
              + inputValue
              + "' violates <inputValues> constraint '"
              + allowedExpr.getExpression()
              + "' on decision '"
              + ownerKey
              + "'");
    }
  }

  private void validateOutputValues(
      final String ownerKey,
      final DmnDecisionTableOutputImpl output,
      final Object outputValue,
      final ScriptContext baseContext) {
    final DmnExpressionImpl allowedExpr = output.getOutputValuesExpression();
    if (allowedExpr == null || allowedExpr.getScriptExpression() == null) {
      return;
    }
    if (allowedExpr.getScriptExpression() == ConstantScriptExpression.TRUE) {
      return;
    }
    final Map<String, Object> base =
        baseContext != null && baseContext.getVariable() != null
            ? baseContext.getVariable()
            : Collections.emptyMap();
    final Map<String, Object> overlay =
        new SingleOverlayMap(
            base, DmnDecisionTableInputImpl.DEFAULT_INPUT_VARIABLE_NAME, outputValue);
    final Either<String, Boolean> result =
        allowedExpr.getScriptExpression().evaluateBoolean(() -> overlay);
    if (result.isLeft()) {
      throw new DmnEvaluationException(
          ownerKey,
          "Failed to validate outputValues '"
              + allowedExpr.getExpression()
              + "' for output '"
              + output.getOutputName()
              + "' on decision '"
              + ownerKey
              + "': "
              + result.getLeft());
    }
    if (!Boolean.TRUE.equals(result.get())) {
      throw new DmnEvaluationException(
          ownerKey,
          "Output '"
              + output.getOutputName()
              + "' value '"
              + outputValue
              + "' violates <outputValues> constraint '"
              + allowedExpr.getExpression()
              + "' on decision '"
              + ownerKey
              + "'");
    }
  }

  protected List<DmnDecisionTableRuleImpl> evaluateInputForAvailableRules(
      final String ownerKey,
      final int conditionIdx,
      final DmnDecisionTableInputImpl input,
      final List<DmnDecisionTableRuleImpl> availableRules,
      final ScriptContext scriptContext) {
    final List<DmnDecisionTableRuleImpl> matchingRules = new ArrayList<>();
    for (final DmnDecisionTableRuleImpl availableRule : availableRules) {
      final DmnExpressionImpl condition = availableRule.getConditions().get(conditionIdx);
      if (isConditionApplicable(ownerKey, input, condition, scriptContext)) {
        matchingRules.add(availableRule);
      }
    }
    return matchingRules;
  }

  protected boolean isConditionApplicable(
      final String ownerKey,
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
          ownerKey,
          "Decision table condition evaluation failed: "
              + condition.getExpression()
              + ", reason: "
              + resultEither.getLeft());
    }
    return Boolean.TRUE.equals(resultEither.get());
  }

  protected void setEvaluationOutput(
      final String ownerKey,
      final DmnDecisionTableImpl decisionTable,
      final List<DmnDecisionTableRuleImpl> matchingRules,
      final Map<DmnDecisionTableRuleImpl, Integer> ruleIndices,
      final ScriptContext scriptContext,
      final DmnDecisionTableEvaluationEventImpl evaluationResult) {
    final List<DmnDecisionTableOutputImpl> decisionTableOutputs = decisionTable.getOutputs();
    if (matchingRules.isEmpty()) {
      // DMN 1.6 §8.2.12：零命中时检查 <defaultOutputEntry>（COLLECT COUNT 保持返 0）
      if (decisionTable.getHitPolicy() != HitPolicyType.COLLECT_COUNT
          && hasAnyDefaultOutputEntry(decisionTableOutputs)) {
        final DmnEvaluatedDecisionRule defaultRule =
            evaluateDefaultOutputEntries(ownerKey, decisionTableOutputs, scriptContext);
        evaluationResult.setMatchingRules(Collections.singletonList(defaultRule));
        return;
      }
      evaluationResult.setMatchingRules(Collections.emptyList());
      return;
    }
    final List<DmnEvaluatedDecisionRule> evaluatedDecisionRules =
        new ArrayList<>(matchingRules.size());
    for (final DmnDecisionTableRuleImpl matchingRule : matchingRules) {
      final int ruleIndex = ruleIndices.getOrDefault(matchingRule, -1);
      final DmnEvaluatedDecisionRule evaluatedRule =
          evaluateMatchingRule(
              ownerKey, decisionTableOutputs, matchingRule, ruleIndex, scriptContext);
      evaluatedDecisionRules.add(evaluatedRule);
    }
    evaluationResult.setMatchingRules(evaluatedDecisionRules);
  }

  private boolean hasAnyDefaultOutputEntry(final List<DmnDecisionTableOutputImpl> outputs) {
    for (final DmnDecisionTableOutputImpl output : outputs) {
      if (isNonEmptyExpression(output.getDefaultOutputEntry())) {
        return true;
      }
    }
    return false;
  }

  private DmnEvaluatedDecisionRule evaluateDefaultOutputEntries(
      final String ownerKey,
      final List<DmnDecisionTableOutputImpl> outputs,
      final ScriptContext scriptContext) {
    final DmnEvaluatedDecisionRuleImpl defaultRule =
        new DmnEvaluatedDecisionRuleImpl(DEFAULT_OUTPUT_RULE_ID, "defaultOutputEntry");
    final Map<String, DmnEvaluatedOutput> outputEntries = new LinkedHashMap<>();
    for (final DmnDecisionTableOutputImpl output : outputs) {
      final DmnExpressionImpl defaultExpr = output.getDefaultOutputEntry();
      final boolean hasExpr = isNonEmptyExpression(defaultExpr);
      if (hasExpr || returnBlankTableOutputAsNull) {
        final Object raw =
            hasExpr ? evaluateOutputEntry(ownerKey, defaultExpr, scriptContext) : null;
        final TypedValue typedValue = output.getTypeDefinition().transform(raw);
        validateOutputValues(
            ownerKey, output, typedValue != null ? typedValue.getValue() : null, scriptContext);
        outputEntries.put(
            output.getOutputName(),
            new DmnEvaluatedOutputImpl(
                output, typedValue != null ? typedValue : Variables.untypedNullValue()));
      }
    }
    defaultRule.setOutputEntries(outputEntries);
    return defaultRule;
  }

  protected DmnEvaluatedDecisionRule evaluateMatchingRule(
      final String ownerKey,
      final List<DmnDecisionTableOutputImpl> decisionTableOutputs,
      final DmnDecisionTableRuleImpl matchingRule,
      final int ruleIndex,
      final ScriptContext scriptContext) {
    final DmnEvaluatedDecisionRuleImpl evaluatedDecisionRule =
        new DmnEvaluatedDecisionRuleImpl(matchingRule, ruleIndex);
    final Map<String, DmnEvaluatedOutput> outputEntries =
        evaluateOutputEntries(ownerKey, decisionTableOutputs, matchingRule, scriptContext);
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
      final String ownerKey,
      final DmnExpressionImpl expression,
      final ScriptContext scriptContext) {
    final Either<String, Object> objectEither =
        expression.getScriptExpression().evaluateObject(scriptContext);
    if (objectEither.isLeft()) {
      throw new DmnEvaluationException(
          ownerKey,
          "Decision table input expression evaluation failed: "
              + expression.getExpression()
              + ", reason: "
              + objectEither.getLeft());
    }
    return objectEither.get();
  }

  protected Map<String, DmnEvaluatedOutput> evaluateOutputEntries(
      final String ownerKey,
      final List<DmnDecisionTableOutputImpl> decisionTableOutputs,
      final DmnDecisionTableRuleImpl matchingRule,
      final ScriptContext scriptContext) {
    final Map<String, DmnEvaluatedOutput> outputEntries = new LinkedHashMap<>();

    for (int outputIdx = 0; outputIdx < decisionTableOutputs.size(); outputIdx++) {
      final DmnExpressionImpl conclusion = matchingRule.getConclusions().get(outputIdx);

      final boolean hasExpr = isNonEmptyExpression(conclusion);
      if (returnBlankTableOutputAsNull || hasExpr) {
        final DmnDecisionTableOutputImpl decisionTableOutput = decisionTableOutputs.get(outputIdx);
        final Object value =
            hasExpr ? evaluateOutputEntry(ownerKey, conclusion, scriptContext) : null;
        final TypedValue typedValue = decisionTableOutput.getTypeDefinition().transform(value);
        // A4 严格校验 <outputValues>（所有命中策略均强制执行）
        validateOutputValues(
            ownerKey,
            decisionTableOutput,
            typedValue != null ? typedValue.getValue() : null,
            scriptContext);
        final DmnEvaluatedOutputImpl evaluatedOutput =
            new DmnEvaluatedOutputImpl(decisionTableOutput, typedValue);
        outputEntries.put(decisionTableOutput.getOutputName(), evaluatedOutput);
      }
    }

    return outputEntries;
  }

  protected Object evaluateOutputEntry(
      final String ownerKey,
      final DmnExpressionImpl conclusion,
      final ScriptContext scriptContext) {
    final Either<String, Object> objectEither =
        conclusion.getScriptExpression().evaluateObject(scriptContext);
    if (objectEither.isLeft()) {
      throw new DmnEvaluationException(
          ownerKey,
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

    final List<DmnDecisionResultEntries> ruleResults = new ArrayList<>();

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
