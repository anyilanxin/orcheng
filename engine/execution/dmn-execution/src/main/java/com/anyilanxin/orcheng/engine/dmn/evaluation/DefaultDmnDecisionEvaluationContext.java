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
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisionliteral.DmnDecisionLiteralExpressionImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableOutputImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.DmnTypeDefinition;
import com.anyilanxin.orcheng.engine.dmn.DmnDecisionResult;
import com.anyilanxin.orcheng.engine.dmn.DmnEngineLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionLogicEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DmnHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.utils.Either;
import java.util.*;

/** Context which evaluates a decision on a given input */
public class DefaultDmnDecisionEvaluationContext {

  protected static final DmnEngineLogger LOG = DmnEngineLogger.ENGINE_LOGGER;
  protected final Map<Class<? extends DmnDecisionLogic>, DmnDecisionEvaluation> evaluationHandlers;

  public DefaultDmnDecisionEvaluationContext(
      final ScriptEngine feelEngine,
      final DmnHitPolicyHandlerRegistry policyHandlerRegistry,
      final boolean returnBlankTableOutputAsNull) {
    evaluationHandlers = new HashMap<>();
    evaluationHandlers.put(
        DmnDecisionTableImpl.class,
        new DecisionTableEvaluation(
            feelEngine, policyHandlerRegistry, returnBlankTableOutputAsNull));
    evaluationHandlers.put(
        DmnDecisionLiteralExpressionImpl.class,
        new DecisionLiteralExpressionEvaluation(feelEngine));
  }

  /**
   * Evaluate a decision with the given script context
   *
   * @param requirementsGraph the decision requirements graph to evaluate
   * @param decisionId decision id
   * @param scriptContext the available variable context
   * @return the result of the decision evaluation
   */
  public DmnDecisionResult evaluateDecision(
      final DmnDecisionRequirementsGraph requirementsGraph,
      final String decisionId,
      final ScriptContext scriptContext) {
    final DmnDecision decision = requirementsGraph.getDecision(decisionId);
    if (decision == null || decision.getKey() == null) {
      throw LOG.unableToFindAnyDecisionTable();
    }
    final Map<String, Object> initialVars =
        scriptContext != null ? scriptContext.getVariable() : null;
    final Map<String, Object> context =
        initialVars != null ? new HashMap<>(initialVars) : new HashMap<>();
    final List<DmnDecision> requiredDecisions = getOrderedDecisions(decision);

    DmnDecisionResult evaluatedResult = null;
    final ScriptContext runtimeContext = () -> context;

    for (final DmnDecision evaluateDecision : requiredDecisions) {
      final DmnDecisionEvaluation decisionEvaluation =
          getDecisionEvaluationHandler(evaluateDecision);
      final Collection<DmnBusinessKnowledge> requiredBkms =
          evaluateDecision.getRequiredBusinessKnowledge();
      if (!requiredBkms.isEmpty()) {
        final Set<DmnBusinessKnowledge> evaluatedBkms =
            Collections.newSetFromMap(new IdentityHashMap<>());
        for (final DmnBusinessKnowledge businessKnowledge : requiredBkms) {
          evaluateBusinessKnowledge(businessKnowledge, context, evaluatedBkms);
        }
      }
      final DmnDecisionLogicEvaluationEvent evaluatedEvent =
          decisionEvaluation.evaluate(evaluateDecision, runtimeContext);
      evaluatedResult = decisionEvaluation.generateDecisionResult(evaluatedEvent);
      if (decision != evaluateDecision) {
        addResultToVariableContext(evaluatedResult, context, evaluateDecision);
      }
    }
    return evaluatedResult;
  }

  private void evaluateBusinessKnowledge(
      final DmnBusinessKnowledge businessKnowledge,
      final Map<String, Object> context,
      final Set<DmnBusinessKnowledge> evaluatedBkms) {
    final List<DmnBusinessKnowledge> requiredBusinessKnowledge =
        getOrderedBusinessKnowledge(businessKnowledge);
    for (final DmnBusinessKnowledge dmnBusinessKnowledge : requiredBusinessKnowledge) {
      if (!evaluatedBkms.add(dmnBusinessKnowledge)) {
        continue;
      }
      final DmnBusinessKnowledgeLogic businessKnowledgeLogic =
          dmnBusinessKnowledge.getBusinessKnowledgeLogic();
      if (businessKnowledgeLogic
          instanceof final DmnBusinessKnowledgeLogicImpl dmnBusinessKnowledgeLogic) {
        final DmnBusinessKnowledgeFunctionImpl knowledgeFunction =
            dmnBusinessKnowledgeLogic.getKnowledgeFunction();
        if (knowledgeFunction == null) {
          throw new DmnEvaluationException(
              "Business knowledge '"
                  + dmnBusinessKnowledge.getKey()
                  + "' is missing knowledgeFunction");
        }
        final DmnExpressionImpl expression = knowledgeFunction.getExpression();
        if (expression == null || expression.getScriptExpression() == null) {
          throw new DmnEvaluationException(
              "Business knowledge '"
                  + dmnBusinessKnowledge.getKey()
                  + "' is missing executable expression");
        }
        final DmnVariableImpl variable = dmnBusinessKnowledgeLogic.getVariable();
        if (variable == null) {
          throw new DmnEvaluationException(
              "Business knowledge '"
                  + dmnBusinessKnowledge.getKey()
                  + "' is missing output variable");
        }
        final List<DmnFormalParameterImpl> parameters = knowledgeFunction.getParameters();
        final Map<String, Object> parameterVariableMap =
            parameters.isEmpty() ? Collections.emptyMap() : new HashMap<>(parameters.size() * 2);
        for (final DmnFormalParameterImpl formalParameter : parameters) {
          final Object value = context.get(formalParameter.getName());
          parameterVariableMap.put(
              formalParameter.getName(),
              formalParameter.getTypeDefinition().transform(value).getValue());
        }
        final ScriptExpression scriptExpression = expression.getScriptExpression();
        final Either<String, Object> objectEither =
            scriptExpression.evaluateObject(() -> parameterVariableMap);
        if (objectEither.isLeft()) {
          throw new DmnEvaluationException(
              "Business knowledge '"
                  + dmnBusinessKnowledge.getKey()
                  + "' evaluation failed: "
                  + expression.getExpression()
                  + ", reason: "
                  + objectEither.getLeft());
        }
        final Object resultObject = objectEither.get();
        final DmnTypeDefinition typeDefinition = variable.getTypeDefinition();
        final String variableName = variable.getName();
        final Object variableValue = typeDefinition.transform(resultObject).getValue();
        context.put(variableName, variableValue);
      }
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
    visitDecision(decision, visiting, visited, requiredDecisions);
  }

  private void visitDecision(
      final DmnDecision decision,
      final Set<DmnDecision> visiting,
      final Set<DmnDecision> visited,
      final List<DmnDecision> requiredDecisions) {
    if (visited.contains(decision)) {
      return;
    }
    if (!visiting.add(decision)) {
      throw new DmnEvaluationException(
          "Cycle detected in decision dependency graph at decision '" + decision.getKey() + "'");
    }
    for (final DmnDecision dmnDecision : decision.getRequiredDecisions()) {
      visitDecision(dmnDecision, visiting, visited, requiredDecisions);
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
    visitBusinessKnowledge(businessKnowledge, visiting, visited, requiredBusinessKnowledge);
  }

  private void visitBusinessKnowledge(
      final DmnBusinessKnowledge businessKnowledge,
      final Set<DmnBusinessKnowledge> visiting,
      final Set<DmnBusinessKnowledge> visited,
      final List<DmnBusinessKnowledge> requiredBusinessKnowledge) {
    if (visited.contains(businessKnowledge)) {
      return;
    }
    if (!visiting.add(businessKnowledge)) {
      throw new DmnEvaluationException(
          "Cycle detected in business knowledge dependency graph at '"
              + businessKnowledge.getKey()
              + "'");
    }
    for (final DmnBusinessKnowledge currentBusinessKnowledge :
        businessKnowledge.getRequiredBusinessKnowledge()) {
      visitBusinessKnowledge(
          currentBusinessKnowledge, visiting, visited, requiredBusinessKnowledge);
    }
    visiting.remove(businessKnowledge);
    visited.add(businessKnowledge);
    requiredBusinessKnowledge.add(businessKnowledge);
  }

  protected DmnDecisionEvaluation getDecisionEvaluationHandler(final DmnDecision decision) {
    final Class<? extends DmnDecisionLogic> key = decision.getDecisionLogic().getClass();
    if (evaluationHandlers.containsKey(key)) {
      return evaluationHandlers.get(key);
    } else {
      throw LOG.decisionLogicTypeNotSupported(decision.getDecisionLogic());
    }
  }

  protected void addResultToVariableContext(
      final DmnDecisionResult evaluatedResult,
      final Map<String, Object> context,
      final DmnDecision evaluatedDecision) {
    final List<Map<String, Object>> resultList = evaluatedResult.getResultList();
    final boolean collectOrRuleOrder =
        isDecisionTableWithCollectOrRuleOrderHitPolicy(evaluatedDecision);
    if (resultList.isEmpty()) {
      if (collectOrRuleOrder && evaluatedDecision.isDecisionTable()) {
        final DmnDecisionTableImpl decisionTable =
            (DmnDecisionTableImpl) evaluatedDecision.getDecisionLogic();
        for (final DmnDecisionTableOutputImpl output : decisionTable.getOutputs()) {
          if (output.getOutputName() != null) {
            context.put(output.getOutputName(), Collections.emptyList());
          }
        }
      }
      return;
    }
    if (resultList.size() == 1 && !collectOrRuleOrder) {
      for (final Map.Entry<String, Object> entry : evaluatedResult.getSingleResult().entrySet()) {
        if (entry.getKey() != null) {
          context.put(entry.getKey(), entry.getValue());
        }
      }
    } else {
      final Set<String> outputs = new LinkedHashSet<>();
      for (final Map<String, Object> resultMap : resultList) {
        outputs.addAll(resultMap.keySet());
      }
      for (final String output : outputs) {
        if (output != null) {
          final List<Object> values = evaluatedResult.collectEntries(output);
          context.put(output, values);
        }
      }
    }
  }

  protected boolean isDecisionTableWithCollectOrRuleOrderHitPolicy(
      final DmnDecision evaluatedDecision) {
    boolean isDecisionTableWithCollectHitPolicy = false;

    if (evaluatedDecision.isDecisionTable()) {
      final DmnDecisionTableImpl decisionTable =
          (DmnDecisionTableImpl) evaluatedDecision.getDecisionLogic();
      isDecisionTableWithCollectHitPolicy =
          decisionTable.getHitPolicy() == HitPolicyType.COLLECT
              || decisionTable.getHitPolicy() == HitPolicyType.RULE_ORDER;
    }

    return isDecisionTableWithCollectHitPolicy;
  }

  protected void generateDecisionEvaluationEvent(
      final List<DmnDecisionLogicEvaluationEvent> evaluatedEvents) {

    DmnDecisionLogicEvaluationEvent rootEvaluatedEvent = null;
    final DmnDecisionEvaluationEventImpl decisionEvaluationEvent =
        new DmnDecisionEvaluationEventImpl();
    long executedDecisionElements = 0L;

    for (final DmnDecisionLogicEvaluationEvent evaluatedEvent : evaluatedEvents) {
      executedDecisionElements += evaluatedEvent.getExecutedDecisionElements();
      rootEvaluatedEvent = evaluatedEvent;
    }

    decisionEvaluationEvent.setDecisionResult(rootEvaluatedEvent);
    decisionEvaluationEvent.setExecutedDecisionInstances(evaluatedEvents.size());
    decisionEvaluationEvent.setExecutedDecisionElements(executedDecisionElements);

    evaluatedEvents.remove(rootEvaluatedEvent);
    decisionEvaluationEvent.setRequiredDecisionResults(evaluatedEvents);
  }
}
