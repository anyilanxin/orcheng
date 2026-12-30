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
package com.anyilanxin.orcheng.bpm.parse.dmn;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.model.dmn.DmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.dmn.HitPolicy;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.BusinessKnowledgeModel;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Decision;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.DecisionTable;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Definitions;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.DmnElementReference;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.EncapsulatedLogic;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.InformationRequirement;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Input;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.InputEntry;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.KnowledgeRequirement;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.LiteralExpression;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Output;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.OutputEntry;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.OutputValues;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.RequiredDecisionReference;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.RequiredInputReference;
import com.anyilanxin.orcheng.bpm.model.dmn.instance.Rule;
import com.anyilanxin.orcheng.bpm.model.xml.instance.ModelElementInstance;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.TransformHelper;
import com.anyilanxin.orcheng.bpm.parse.exception.DmnParseException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * DMN 模型校验器，校验 DRG/BKM 依赖无环、命中策略与聚合器合法性、规则列数一致性、必填子元素与表达式语言支持情况。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class DmnValidator {

  /**
   * 校验 DMN 模型实例。
   *
   * @param modelInstance 待校验的 DMN 模型实例
   * @return 校验失败原因；通过时返回 null
   */
  public String validate(final DmnModelInstance modelInstance) {
    if (modelInstance == null) {
      return "DMN model instance must not be null";
    }
    final Definitions definitions = modelInstance.getDefinitions();
    if (definitions == null) {
      return "DMN definitions root element is missing";
    }
    final String globalLangError =
        validateLanguage(definitions.getExpressionLanguage(), "definitions");
    if (globalLangError != null) {
      return globalLangError;
    }

    final Collection<Decision> decisions = modelInstance.getModelElementsByType(Decision.class);
    final Collection<BusinessKnowledgeModel> bkms =
        modelInstance.getModelElementsByType(BusinessKnowledgeModel.class);

    final Set<String> seenIds = new HashSet<>();
    for (final Decision decision : decisions) {
      final String idError = validateUniqueId(decision.getId(), "Decision", seenIds);
      if (idError != null) {
        return idError;
      }
      final String ttl = decision.getOrchengHistoryTimeToLiveString();
      if (ttl != null && !ttl.isBlank()) {
        try {
          if (Integer.parseInt(ttl.trim()) < 0) {
            return "Decision '"
                + decision.getId()
                + "' has negative historyTimeToLive '"
                + ttl
                + "'";
          }
        } catch (final NumberFormatException e) {
          return "Decision '"
              + decision.getId()
              + "' has invalid historyTimeToLive '"
              + ttl
              + "': expected non-negative integer days";
        }
      }
    }
    for (final BusinessKnowledgeModel bkm : bkms) {
      final String idError = validateUniqueId(bkm.getId(), "BusinessKnowledgeModel", seenIds);
      if (idError != null) {
        return idError;
      }
    }

    final String decisionCycleError = validateDecisionCycles(modelInstance, decisions);
    if (decisionCycleError != null) {
      return decisionCycleError;
    }
    final String bkmCycleError = validateBusinessKnowledgeCycles(bkms);
    if (bkmCycleError != null) {
      return bkmCycleError;
    }

    for (final Decision decision : decisions) {
      if (decision.getExpression() instanceof final DecisionTable table) {
        final String tableError = validateDecisionTable(decision.getId(), table);
        if (tableError != null) {
          return tableError;
        }
      } else if (decision.getExpression() instanceof final LiteralExpression literal) {
        if (decision.getVariable() == null) {
          return "Decision '" + decision.getId() + "' literal expression is missing <variable>";
        }
        final String langError =
            validateLanguage(
                literal.getExpressionLanguage(), "decision '" + decision.getId() + "' expression");
        if (langError != null) {
          return langError;
        }
      } else if (decision.getExpression() != null) {
        return "Decision '"
            + decision.getId()
            + "' only supports decisionTable or literalExpression, found "
            + decision.getExpression().getElementType().getTypeName();
      }
      for (final InformationRequirement req : decision.getInformationRequirements()) {
        if (!hasValidRequiredTarget(modelInstance, req, RequiredDecisionReference.class)
            && !hasValidRequiredTarget(modelInstance, req, RequiredInputReference.class)) {
          return "Decision '"
              + decision.getId()
              + "' has <informationRequirement> with missing requiredDecision/requiredInput";
        }
      }
      for (final KnowledgeRequirement req : decision.getKnowledgeRequirements()) {
        if (req.getRequiredKnowledge() == null) {
          return "Decision '"
              + decision.getId()
              + "' has <knowledgeRequirement> with missing requiredKnowledge";
        }
      }
    }

    for (final BusinessKnowledgeModel bkm : bkms) {
      final EncapsulatedLogic logic = bkm.getEncapsulatedLogic();
      if (logic != null) {
        if (bkm.getVariable() == null) {
          return "BusinessKnowledgeModel '" + bkm.getId() + "' is missing <variable>";
        }
        if (logic.getExpression() == null) {
          return "BusinessKnowledgeModel '"
              + bkm.getId()
              + "' encapsulatedLogic is missing expression";
        }
        if (logic.getExpression() instanceof final LiteralExpression literal) {
          final String langError =
              validateLanguage(
                  literal.getExpressionLanguage(), "businessKnowledgeModel '" + bkm.getId() + "'");
          if (langError != null) {
            return langError;
          }
        } else if (logic.getExpression() instanceof final DecisionTable table) {
          final String tableError = validateDecisionTable(bkm.getId(), table);
          if (tableError != null) {
            return tableError;
          }
        } else {
          return "BusinessKnowledgeModel '"
              + bkm.getId()
              + "' encapsulatedLogic only supports literalExpression or decisionTable";
        }
      }
    }
    return null;
  }

  private String validateDecisionCycles(
      final DmnModelInstance modelInstance, final Collection<Decision> decisions) {
    final Set<Decision> visiting = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<Decision> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (final Decision decision : decisions) {
      final String error = checkDecisionCycle(modelInstance, decision, visiting, visited);
      if (error != null) {
        return error;
      }
    }
    return null;
  }

  private String checkDecisionCycle(
      final DmnModelInstance modelInstance,
      final Decision decision,
      final Set<Decision> visiting,
      final Set<Decision> visited) {
    if (visited.contains(decision)) {
      return null;
    }
    if (!visiting.add(decision)) {
      return "Cycle detected in decision informationRequirement graph at decision '"
          + decision.getId()
          + "'";
    }
    for (final InformationRequirement req : decision.getInformationRequirements()) {
      final ModelElementInstance target =
          resolveRequiredTarget(modelInstance, req, RequiredDecisionReference.class);
      if (target instanceof final Decision required) {
        final String error = checkDecisionCycle(modelInstance, required, visiting, visited);
        if (error != null) {
          return error;
        }
      }
    }
    visiting.remove(decision);
    visited.add(decision);
    return null;
  }

  private String validateBusinessKnowledgeCycles(final Collection<BusinessKnowledgeModel> bkms) {
    final Set<BusinessKnowledgeModel> visiting = Collections.newSetFromMap(new IdentityHashMap<>());
    final Set<BusinessKnowledgeModel> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (final BusinessKnowledgeModel bkm : bkms) {
      final String error = checkBusinessKnowledgeCycle(bkm, visiting, visited);
      if (error != null) {
        return error;
      }
    }
    return null;
  }

  private String checkBusinessKnowledgeCycle(
      final BusinessKnowledgeModel bkm,
      final Set<BusinessKnowledgeModel> visiting,
      final Set<BusinessKnowledgeModel> visited) {
    if (visited.contains(bkm)) {
      return null;
    }
    if (!visiting.add(bkm)) {
      return "Cycle detected in knowledgeRequirement graph at businessKnowledgeModel '"
          + bkm.getId()
          + "'";
    }
    for (final KnowledgeRequirement req : bkm.getKnowledgeRequirement()) {
      final BusinessKnowledgeModel required = req.getRequiredKnowledge();
      if (required == null) {
        return "BusinessKnowledgeModel '"
            + bkm.getId()
            + "' has <knowledgeRequirement> with missing requiredKnowledge";
      }
      final String error = checkBusinessKnowledgeCycle(required, visiting, visited);
      if (error != null) {
        return error;
      }
    }
    visiting.remove(bkm);
    visited.add(bkm);
    return null;
  }

  private String validateDecisionTable(final String decisionId, final DecisionTable table) {
    final HitPolicy hitPolicy =
        table.getHitPolicy() == null ? HitPolicy.UNIQUE : table.getHitPolicy();
    final BuiltinAggregator aggregation = table.getAggregation();
    final HitPolicyType hitPolicyType;
    try {
      hitPolicyType = HitPolicyType.getHitPolicyType(hitPolicy, aggregation);
    } catch (final IllegalArgumentException e) {
      return "Decision '"
          + decisionId
          + "' has invalid hitPolicy/aggregation: "
          + hitPolicy
          + "/"
          + aggregation;
    }

    final Collection<Input> inputs = table.getInputs();
    final Collection<Output> outputs = table.getOutputs();
    final Collection<Rule> rules = table.getRules();

    for (final Input input : inputs) {
      if (input.getInputExpression() == null) {
        return "Decision '"
            + decisionId
            + "' input '"
            + input.getId()
            + "' is missing <inputExpression>";
      }
      final String langError =
          validateLanguage(
              input.getInputExpression().getExpressionLanguage(),
              "decision '" + decisionId + "' input '" + input.getId() + "'");
      if (langError != null) {
        return langError;
      }
      if (input.getInputValues() != null) {
        final String valuesLangError =
            validateLanguage(
                input.getInputValues().getExpressionLanguage(),
                "decision '" + decisionId + "' input '" + input.getId() + "' inputValues");
        if (valuesLangError != null) {
          return valuesLangError;
        }
      }
    }

    if (hitPolicyType == HitPolicyType.PRIORITY || hitPolicyType == HitPolicyType.OUTPUT_ORDER) {
      boolean hasOutputValues = false;
      for (final Output output : outputs) {
        final OutputValues ov = output.getOutputValues();
        if (ov != null && ov.getText() != null) {
          final List<String> parsed =
              TransformHelper.parseOutputValues(ov.getText().getTextContent());
          if (!parsed.isEmpty()) {
            hasOutputValues = true;
            break;
          }
        }
      }
      if (!hasOutputValues) {
        return "Decision '"
            + decisionId
            + "' hitPolicy "
            + hitPolicyType
            + " requires at least one output with <outputValues>";
      }
    }

    for (final Output output : outputs) {
      if (output.getDefaultOutputEntry() != null) {
        final String langError =
            validateLanguage(
                output.getDefaultOutputEntry().getExpressionLanguage(),
                "decision '" + decisionId + "' output '" + output.getId() + "' defaultOutputEntry");
        if (langError != null) {
          return langError;
        }
      }
    }

    for (final Rule rule : rules) {
      final Collection<InputEntry> inputEntries = rule.getInputEntries();
      if (inputEntries.size() != inputs.size()) {
        return "Decision '"
            + decisionId
            + "' rule '"
            + rule.getId()
            + "' has "
            + inputEntries.size()
            + " input entries, expected "
            + inputs.size();
      }
      final Collection<OutputEntry> outputEntries = rule.getOutputEntries();
      if (outputEntries.size() != outputs.size()) {
        return "Decision '"
            + decisionId
            + "' rule '"
            + rule.getId()
            + "' has "
            + outputEntries.size()
            + " output entries, expected "
            + outputs.size();
      }
      for (final InputEntry entry : inputEntries) {
        final String langError =
            validateLanguage(
                entry.getExpressionLanguage(),
                "decision '" + decisionId + "' inputEntry '" + entry.getId() + "'");
        if (langError != null) {
          return langError;
        }
      }
      for (final OutputEntry entry : outputEntries) {
        final String langError =
            validateLanguage(
                entry.getExpressionLanguage(),
                "decision '" + decisionId + "' outputEntry '" + entry.getId() + "'");
        if (langError != null) {
          return langError;
        }
      }
    }
    return null;
  }

  private static boolean hasValidRequiredTarget(
      final DmnModelInstance modelInstance,
      final InformationRequirement req,
      final Class<? extends DmnElementReference> refType) {
    return resolveRequiredTarget(modelInstance, req, refType) != null;
  }

  private static ModelElementInstance resolveRequiredTarget(
      final DmnModelInstance modelInstance,
      final InformationRequirement req,
      final Class<? extends DmnElementReference> refType) {
    // 规避悬空引用时 ElementReferenceImpl 抛 ModelException，以及 dmn-model 存量 InputData/InputDataReference 同名
    // QName 冲突
    // 导致的 getRequiredInput() ClassCastException；直接按 href 查模型元素表。
    final DmnElementReference ref = (DmnElementReference) req.getUniqueChildElementByType(refType);
    if (ref == null) {
      return null;
    }
    final String href = ref.getHref();
    if (href == null || href.isBlank()) {
      return null;
    }
    final String targetId = href.startsWith("#") ? href.substring(1) : href;
    return targetId.isBlank() ? null : modelInstance.getModelElementById(targetId);
  }

  private String validateUniqueId(
      final String id, final String elementKind, final Set<String> seenIds) {
    if (id == null || id.isBlank()) {
      return elementKind + " id must not be null or blank";
    }
    if (!seenIds.add(id)) {
      return "Duplicate " + elementKind + " id: '" + id + "'";
    }
    return null;
  }

  private String validateLanguage(final String language, final String location) {
    try {
      TransformHelper.resolveLanguage(language);
      return null;
    } catch (final DmnParseException e) {
      return "Unsupported expressionLanguage at " + location + ": " + language;
    }
  }
}
