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

import com.anyilanxin.orcheng.bpm.parse.dmn.element.*;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.businessknowledge.DmnBusinessKnowledgeFunctionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.businessknowledge.DmnBusinessKnowledgeImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.businessknowledge.DmnBusinessKnowledgeLogicImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.businessknowledge.DmnFormalParameterImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.common.DmnVariableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.DmnDecisionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.DmnDecisionLogic;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.DmnTypeDefinition;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResult;
import com.anyilanxin.orcheng.engine.dmn.DmnEngineFactory;
import com.anyilanxin.orcheng.engine.dmn.DmnEngineLogger;
import com.anyilanxin.orcheng.engine.dmn.DmnEvaluationOutcome;
import com.anyilanxin.orcheng.engine.dmn.DmnResultConverter;
import com.anyilanxin.orcheng.engine.dmn.EvaluatedDecisionTrace;
import com.anyilanxin.orcheng.engine.dmn.EvaluatedInputTrace;
import com.anyilanxin.orcheng.engine.dmn.EvaluatedOutputTrace;
import com.anyilanxin.orcheng.engine.dmn.MatchedRuleTrace;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionLiteralExpressionEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionLogicEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionTableEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedInput;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnEvaluatedDecisionRuleImpl;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEngineException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnHitPolicyException;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.utils.Either;
import java.util.*;

/**
 * DMN DRG / BKM 求值协调器：
 *
 * <ul>
 *   <li>经 {@link DecisionLogicEvaluatorRegistry} 统一分派 Decision 与 BKM 逻辑（支持 LiteralExpression 与
 *       DecisionTable）；
 *   <li>BKM 求值可见上游 BKM 结果，且正式参数显式覆盖同名变量；
 *   <li>DRD 上游传播支持 {@code COLLECT}/{@code RULE_ORDER}/{@code OUTPUT_ORDER} 列表语义、单匿名输出与命名空间隔离防覆盖；
 *   <li>内置 {@code maxDrgDepth} / {@code maxEvaluatedDecisions} / {@code maxTracedRules} 防 OOM 守卫。
 * </ul>
 */
public class DefaultDmnDecisionEvaluationContext {

  protected static final DmnEngineLogger LOG = new DmnEngineLogger();
  private final DecisionLogicEvaluatorRegistry evaluatorRegistry;
  private final int maxDrgDepth;
  private final int maxEvaluatedDecisions;
  private final int maxTracedRules;

  public DefaultDmnDecisionEvaluationContext(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull) {
    this(
        feelEngine,
        policyHandlerRegistry,
        returnBlankTableOutputAsNull,
        DmnEngineFactory.DEFAULT_MAX_DRG_DEPTH,
        DmnEngineFactory.DEFAULT_MAX_EVALUATED_DECISIONS,
        DmnEngineFactory.DEFAULT_MAX_MATCHED_RULES,
        DmnEngineFactory.DEFAULT_MAX_TRACED_RULES);
  }

  public DefaultDmnDecisionEvaluationContext(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull,
      final int maxDrgDepth,
      final int maxEvaluatedDecisions,
      final int maxMatchedRules,
      final int maxTracedRules) {
    this.evaluatorRegistry =
        new DecisionLogicEvaluatorRegistry(
            feelEngine, policyHandlerRegistry, returnBlankTableOutputAsNull, maxMatchedRules);
    this.maxDrgDepth = maxDrgDepth;
    this.maxEvaluatedDecisions = maxEvaluatedDecisions;
    this.maxTracedRules = maxTracedRules;
  }

  public DmnDecisionResult evaluateDecision(
      final DmnDecisionRequirementsGraph requirementsGraph,
      final String decisionId,
      final ScriptContext scriptContext) {
    final Map<String, Object> variables =
        scriptContext != null ? scriptContext.getVariable() : null;
    return evaluateDecisionWithTrace(requirementsGraph, decisionId, variables).result();
  }

  public DmnEvaluationOutcome evaluateDecisionWithTrace(
      final DmnDecisionRequirementsGraph requirementsGraph,
      final String decisionId,
      final Map<String, Object> variables) {
    if (requirementsGraph == null || decisionId == null) {
      throw LOG.unableToFindAnyDecisionTable();
    }
    final DmnDecision decision = requirementsGraph.getDecision(decisionId);
    if (decision == null || decision.getKey() == null) {
      throw LOG.unableToFindAnyDecisionTable();
    }
    return evaluateDecisionWithTrace(decision, variables);
  }

  public DmnEvaluationOutcome evaluateDecisionWithTrace(
      final DmnDecision decision, final Map<String, Object> variables) {
    if (decision == null || decision.getKey() == null) {
      throw LOG.unableToFindAnyDecisionTable();
    }
    final Map<String, Object> context =
        variables != null ? new HashMap<>(variables) : new HashMap<>();
    final Set<String> protectedDecisionKeys = new HashSet<>();
    final List<DmnDecision> requiredDecisions = getOrderedDecisions(decision);
    if (requiredDecisions.size() > maxEvaluatedDecisions) {
      throw new DmnEvaluationException(
          decision.getKey(),
          "DRG requires evaluating "
              + requiredDecisions.size()
              + " decisions, exceeding maxEvaluatedDecisions="
              + maxEvaluatedDecisions);
    }

    final ScriptContext runtimeContext = () -> context;
    final Map<DmnBusinessKnowledge, Map.Entry<String, Object>> evaluatedBkmCache =
        new IdentityHashMap<>();
    final List<EvaluatedDecisionTrace> traces = new ArrayList<>(requiredDecisions.size());
    final boolean[] traceTruncated = {false};

    DmnDecisionResult evaluatedResult = null;
    Object convertedTargetResult = null;
    String targetHitPolicy = null;

    for (final DmnDecision current : requiredDecisions) {
      try {
        final DmnDecisionLogic logic = current.getDecisionLogic();
        if (logic == null) {
          throw new DmnEvaluationException(
              current.getKey(), "Decision '" + current.getKey() + "' is missing decisionLogic");
        }
        final DmnDecisionEvaluation decisionEvaluation = evaluatorRegistry.getEvaluator(logic);
        final Collection<DmnBusinessKnowledge> requiredBkms =
            current.getRequiredBusinessKnowledge();
        if (!requiredBkms.isEmpty()) {
          for (final DmnBusinessKnowledge businessKnowledge : requiredBkms) {
            evaluateBusinessKnowledge(
                current.getKey(), businessKnowledge, context, evaluatedBkmCache);
          }
        }
        final DmnDecisionLogicEvaluationEvent evaluatedEvent =
            decisionEvaluation.evaluate(current, runtimeContext);
        evaluatedResult = decisionEvaluation.generateDecisionResult(evaluatedEvent);
        final Object convertedValue = DmnResultConverter.toValue(current, evaluatedResult);
        final String hitPolicy = extractHitPolicy(current);
        traces.add(
            buildDecisionTrace(current, hitPolicy, evaluatedEvent, convertedValue, traceTruncated));

        if (current != decision) {
          addResultToVariableContext(
              evaluatedResult, convertedValue, context, current, protectedDecisionKeys);
        } else {
          convertedTargetResult = convertedValue;
          targetHitPolicy = hitPolicy;
        }
      } catch (final DmnEvaluationException e) {
        if (e.getFailedDecisionKey() == null) {
          throw new DmnEvaluationException(current.getKey(), e.getMessage(), e);
        }
        throw e;
      } catch (final DmnHitPolicyException e) {
        if (e.getFailedDecisionKey() == null) {
          throw new DmnHitPolicyException(current.getKey(), e.getMessage(), e);
        }
        throw e;
      } catch (final DmnEngineException e) {
        throw new DmnEvaluationException(current.getKey(), e.getMessage(), e);
      }
    }

    return new DmnEvaluationOutcome(
        decision.getKey(),
        decision.getName(),
        targetHitPolicy,
        evaluatedResult,
        convertedTargetResult,
        traces,
        traceTruncated[0]);
  }

  private void evaluateBusinessKnowledge(
      final String callerDecisionKey,
      final DmnBusinessKnowledge businessKnowledge,
      final Map<String, Object> context,
      final Map<DmnBusinessKnowledge, Map.Entry<String, Object>> evaluatedBkmCache) {
    final List<DmnBusinessKnowledge> orderedBkms = getOrderedBusinessKnowledge(businessKnowledge);
    final Map<String, Object> upstreamBkmOutputs = new HashMap<>();

    for (final DmnBusinessKnowledge bkm : orderedBkms) {
      final Map.Entry<String, Object> cached = evaluatedBkmCache.get(bkm);
      if (cached != null) {
        // 菱形 BKM 依赖命中单次 Decision 级缓存：直接把共享上游输出注入当前调用方作用域（ENG-P1-41）
        upstreamBkmOutputs.put(cached.getKey(), cached.getValue());
        continue;
      }
      final DmnBusinessKnowledgeLogic bkmLogic = bkm.getBusinessKnowledgeLogic();
      if (!(bkmLogic instanceof final DmnBusinessKnowledgeLogicImpl logicImpl)) {
        continue;
      }
      final DmnBusinessKnowledgeFunctionImpl knowledgeFunction = logicImpl.getKnowledgeFunction();
      if (knowledgeFunction == null) {
        throw new DmnEvaluationException(
            callerDecisionKey,
            "Business knowledge '" + bkm.getKey() + "' is missing knowledgeFunction");
      }
      final DmnVariableImpl variable = logicImpl.getVariable();
      if (variable == null) {
        throw new DmnEvaluationException(
            callerDecisionKey,
            "Business knowledge '" + bkm.getKey() + "' is missing output variable");
      }

      // BKM 执行作用域：先暴露上游已求值 BKM 输出，再以正式参数覆盖（保证参数优先且上游可见）
      final Map<String, Object> bkmScope = new HashMap<>(upstreamBkmOutputs);
      for (final DmnFormalParameterImpl formalParameter : knowledgeFunction.getParameters()) {
        final Object rawArg = context.get(formalParameter.getName());
        final Object typedArg = formalParameter.getTypeDefinition().transform(rawArg).getValue();
        bkmScope.put(formalParameter.getName(), typedArg);
      }

      final Object resultObject;
      if (knowledgeFunction.getDecisionLogic() instanceof final DmnDecisionTableImpl tableLogic) {
        final DecisionTableEvaluation tableEval =
            (DecisionTableEvaluation) evaluatorRegistry.getEvaluator(tableLogic);
        final DmnDecisionTableEvaluationEvent event =
            tableEval.evaluateTableStandalone(bkm.getKey(), tableLogic, () -> bkmScope);
        final DmnDecisionResult tableResult = tableEval.generateDecisionResult(event);
        resultObject = DmnResultConverter.toDecisionTableValue(tableLogic, tableResult);
      } else if (knowledgeFunction.getExpression() != null
          && knowledgeFunction.getExpression().getScriptExpression() != null) {
        final DmnExpressionImpl expression = knowledgeFunction.getExpression();
        final ScriptExpression scriptExpression = expression.getScriptExpression();
        final Either<String, Object> objectEither = scriptExpression.evaluateObject(() -> bkmScope);
        if (objectEither.isLeft()) {
          throw new DmnEvaluationException(
              callerDecisionKey,
              "Business knowledge '"
                  + bkm.getKey()
                  + "' evaluation failed: "
                  + expression.getExpression()
                  + ", reason: "
                  + objectEither.getLeft());
        }
        resultObject = objectEither.get();
      } else {
        throw new DmnEvaluationException(
            callerDecisionKey,
            "Business knowledge '"
                + bkm.getKey()
                + "' is missing executable expression or decisionTable");
      }

      final DmnTypeDefinition typeDefinition = variable.getTypeDefinition();
      final String variableName = variable.getName();
      final Object variableValue = typeDefinition.transform(resultObject).getValue();
      evaluatedBkmCache.put(
          bkm, new AbstractMap.SimpleImmutableEntry<>(variableName, variableValue));
      upstreamBkmOutputs.put(variableName, variableValue);
      context.put(variableName, variableValue);
    }
  }

  private List<DmnDecision> getOrderedDecisions(final DmnDecision decision) {
    if (decision instanceof final DmnDecisionImpl decisionImpl) {
      final List<DmnDecision> cached = decisionImpl.getCachedTopologicalOrder();
      if (cached != null) {
        return cached;
      }
      final List<DmnDecision> ordered = new ArrayList<>();
      buildDecisionTree(decision, ordered);
      final List<DmnDecision> immutable = List.copyOf(ordered);
      decisionImpl.setCachedTopologicalOrder(immutable);
      return immutable;
    }
    final List<DmnDecision> ordered = new ArrayList<>();
    buildDecisionTree(decision, ordered);
    return ordered;
  }

  private List<DmnBusinessKnowledge> getOrderedBusinessKnowledge(
      final DmnBusinessKnowledge businessKnowledge) {
    if (businessKnowledge instanceof final DmnBusinessKnowledgeImpl bkmImpl) {
      final List<DmnBusinessKnowledge> cached = bkmImpl.getCachedTopologicalOrder();
      if (cached != null) {
        return cached;
      }
      final List<DmnBusinessKnowledge> ordered = new ArrayList<>();
      buildBusinessKnowledgeTree(businessKnowledge, ordered);
      final List<DmnBusinessKnowledge> immutable = List.copyOf(ordered);
      bkmImpl.setCachedTopologicalOrder(immutable);
      return immutable;
    }
    final List<DmnBusinessKnowledge> ordered = new ArrayList<>();
    buildBusinessKnowledgeTree(businessKnowledge, ordered);
    return ordered;
  }

  protected void buildDecisionTree(
      final DmnDecision decision, final List<DmnDecision> requiredDecisions) {
    final Set<DmnDecision> visiting = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<DmnDecision> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    visitDecision(decision, visiting, visited, requiredDecisions, 0);
  }

  private void visitDecision(
      final DmnDecision decision,
      final Set<DmnDecision> visiting,
      final Set<DmnDecision> visited,
      final List<DmnDecision> requiredDecisions,
      final int depth) {
    if (depth > maxDrgDepth) {
      throw new DmnEvaluationException(
          decision.getKey(),
          "DRG dependency depth exceeded maxDrgDepth="
              + maxDrgDepth
              + " at '"
              + decision.getKey()
              + "'");
    }
    if (visited.contains(decision)) {
      return;
    }
    if (!visiting.add(decision)) {
      throw new DmnEvaluationException(
          decision.getKey(),
          "Cycle detected in decision dependency graph at decision '" + decision.getKey() + "'");
    }
    for (final DmnDecision dmnDecision : decision.getRequiredDecisions()) {
      visitDecision(dmnDecision, visiting, visited, requiredDecisions, depth + 1);
    }
    visiting.remove(decision);
    visited.add(decision);
    requiredDecisions.add(decision);
  }

  protected void buildBusinessKnowledgeTree(
      final DmnBusinessKnowledge businessKnowledge,
      final List<DmnBusinessKnowledge> requiredBusinessKnowledge) {
    final Set<DmnBusinessKnowledge> visiting = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<DmnBusinessKnowledge> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    visitBusinessKnowledge(businessKnowledge, visiting, visited, requiredBusinessKnowledge, 0);
  }

  private void visitBusinessKnowledge(
      final DmnBusinessKnowledge businessKnowledge,
      final Set<DmnBusinessKnowledge> visiting,
      final Set<DmnBusinessKnowledge> visited,
      final List<DmnBusinessKnowledge> requiredBusinessKnowledge,
      final int depth) {
    if (depth > maxDrgDepth) {
      throw new DmnEvaluationException(
          businessKnowledge.getKey(),
          "BKM dependency depth exceeded maxDrgDepth="
              + maxDrgDepth
              + " at '"
              + businessKnowledge.getKey()
              + "'");
    }
    if (visited.contains(businessKnowledge)) {
      return;
    }
    if (!visiting.add(businessKnowledge)) {
      throw new DmnEvaluationException(
          businessKnowledge.getKey(),
          "Cycle detected in business knowledge dependency graph at '"
              + businessKnowledge.getKey()
              + "'");
    }
    for (final DmnBusinessKnowledge currentBusinessKnowledge :
        businessKnowledge.getRequiredBusinessKnowledge()) {
      visitBusinessKnowledge(
          currentBusinessKnowledge, visiting, visited, requiredBusinessKnowledge, depth + 1);
    }
    visiting.remove(businessKnowledge);
    visited.add(businessKnowledge);
    requiredBusinessKnowledge.add(businessKnowledge);
  }

  /**
   * DRD 上游结果传播：
   *
   * <ul>
   *   <li>支持 {@code COLLECT}/{@code RULE_ORDER}/{@code OUTPUT_ORDER} 多值列表语义；
   *   <li>支持单匿名输出（键为 null 或空白）写入 {@code variableName} 或 {@code decisionKey}；
   *   <li>在命名空间键（{@code variableName} / {@code decisionKey}）下保存完整决策结果防碰撞，命名输出仅在不覆盖已有决策命名空间键时写入顶层。
   * </ul>
   */
  protected void addResultToVariableContext(
      final DmnDecisionResult evaluatedResult,
      final Object convertedValue,
      final Map<String, Object> context,
      final DmnDecision evaluatedDecision,
      final Set<String> protectedDecisionKeys) {
    final String namespaceKey = resolveNamespaceKey(evaluatedDecision);
    if (namespaceKey != null) {
      context.put(namespaceKey, convertedValue);
      protectedDecisionKeys.add(namespaceKey);
    }
    if (evaluatedDecision.getKey() != null && !evaluatedDecision.getKey().equals(namespaceKey)) {
      context.put(evaluatedDecision.getKey(), convertedValue);
      protectedDecisionKeys.add(evaluatedDecision.getKey());
    }

    final List<Map<String, Object>> resultList = evaluatedResult.getResultList();
    final boolean listPolicy = DmnResultConverter.isListPolicy(evaluatedDecision);

    if (resultList.isEmpty()) {
      if (listPolicy && evaluatedDecision.isDecisionTable()) {
        final DmnDecisionTableImpl decisionTable =
            (DmnDecisionTableImpl) evaluatedDecision.getDecisionLogic();
        for (final DmnDecisionTableOutputImpl output : decisionTable.getOutputs()) {
          final String outName = output.getOutputName();
          if (outName != null && !outName.isBlank() && !protectedDecisionKeys.contains(outName)) {
            context.put(outName, Collections.emptyList());
          }
        }
      }
      return;
    }

    if (resultList.size() == 1 && !listPolicy) {
      for (final Map.Entry<String, Object> entry : evaluatedResult.getSingleResult().entrySet()) {
        final String key = entry.getKey();
        if (key != null && !key.isBlank() && !protectedDecisionKeys.contains(key)) {
          context.put(key, entry.getValue());
        }
      }
    } else {
      final Set<String> outputs = new LinkedHashSet<>();
      for (final Map<String, Object> resultMap : resultList) {
        outputs.addAll(resultMap.keySet());
      }
      for (final String output : outputs) {
        if (output != null && !output.isBlank() && !protectedDecisionKeys.contains(output)) {
          context.put(output, evaluatedResult.collectEntries(output));
        }
      }
    }
  }

  private static String resolveNamespaceKey(final DmnDecision decision) {
    final String varName = decision.getVariableName();
    if (varName != null && !varName.isBlank()) {
      return varName;
    }
    return decision.getKey();
  }

  private static String extractHitPolicy(final DmnDecision decision) {
    if (decision.isDecisionTable()) {
      final DmnDecisionTableImpl table = (DmnDecisionTableImpl) decision.getDecisionLogic();
      return table.getHitPolicy() != null ? table.getHitPolicy().name() : null;
    }
    return null;
  }

  private EvaluatedDecisionTrace buildDecisionTrace(
      final DmnDecision decision,
      final String hitPolicy,
      final DmnDecisionLogicEvaluationEvent event,
      final Object convertedValue,
      final boolean[] traceTruncated) {
    if (event instanceof final DmnDecisionTableEvaluationEvent tableEvent) {
      final List<EvaluatedInputTrace> inputs = new ArrayList<>(tableEvent.getInputs().size());
      for (final DmnEvaluatedInput input : tableEvent.getInputs()) {
        inputs.add(new EvaluatedInputTrace(input.getId(), input.getName(), input.getValue()));
      }
      final List<DmnEvaluatedDecisionRule> rules = tableEvent.getMatchingRules();
      final int limit = Math.min(rules.size(), maxTracedRules);
      if (rules.size() > maxTracedRules) {
        traceTruncated[0] = true;
      }
      final List<MatchedRuleTrace> ruleTraces = new ArrayList<>(limit);
      for (int i = 0; i < limit; i++) {
        final DmnEvaluatedDecisionRule rule = rules.get(i);
        final int ruleIndex =
            rule instanceof final DmnEvaluatedDecisionRuleImpl impl ? impl.getRuleIndex() : i;
        final String desc =
            rule instanceof final DmnEvaluatedDecisionRuleImpl impl ? impl.getDescription() : null;
        final List<EvaluatedOutputTrace> outputs = new ArrayList<>();
        if (rule.getOutputEntries() != null) {
          for (final DmnEvaluatedOutput out : rule.getOutputEntries().values()) {
            final Object val = out.getValue() != null ? out.getValue().getValue() : null;
            outputs.add(new EvaluatedOutputTrace(out.getId(), out.getOutputName(), val));
          }
        }
        ruleTraces.add(new MatchedRuleTrace(rule.getId(), ruleIndex, desc, outputs));
      }
      return new EvaluatedDecisionTrace(
          decision.getKey(),
          decision.getName(),
          "DECISION_TABLE",
          hitPolicy,
          convertedValue,
          inputs,
          ruleTraces);
    }
    if (event instanceof final DmnDecisionLiteralExpressionEvaluationEvent literalEvent) {
      final Object val =
          literalEvent.getOutputValue() != null ? literalEvent.getOutputValue().getValue() : null;
      return new EvaluatedDecisionTrace(
          decision.getKey(),
          decision.getName(),
          "LITERAL_EXPRESSION",
          null,
          val,
          List.of(),
          List.of());
    }
    return new EvaluatedDecisionTrace(
        decision.getKey(),
        decision.getName(),
        "UNKNOWN",
        hitPolicy,
        convertedValue,
        List.of(),
        List.of());
  }
}
