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
package com.anyilanxin.orcheng.bpm.parse.bpmn;

import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ConditionExpression;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.ConditionalEventDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.MultiInstanceLoopCharacteristics;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.SequenceFlow;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengAssignmentDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengCalledDecision;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengCalledElement;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengLoopCharacteristics;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengTaskDefinition;
import com.anyilanxin.orcheng.bpm.model.bpmn.traversal.ModelWalker;
import com.anyilanxin.orcheng.bpm.model.bpmn.validation.ValidationVisitor;
import com.anyilanxin.orcheng.bpm.model.bpmn.validation.orcheng.OrchengDesignTimeValidators;
import com.anyilanxin.orcheng.bpm.model.xml.impl.validation.ModelValidationResultsImpl;
import com.anyilanxin.orcheng.bpm.model.xml.validation.ValidationResults;
import com.anyilanxin.orcheng.engine.script.ScriptEngine;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;

/**
 * BPMN 模型校验器：以设计期校验规则集合遍历模型，并可选对全部 {@code =} 前缀表达式执行语法校验。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BpmnValidator {
  /** 设计期校验访问器（规则集合静态共享，访问器本身带重置能力可重复使用） */
  private final ValidationVisitor designTimeValidator;

  /** 校验结果格式化器 */
  private final BpmnValidationErrorFormatter formatter = new BpmnValidationErrorFormatter();

  /** 校验结果输出的最大条数 */
  private final int maxCollectedResults;

  /** 可选表达式语法校验引擎（由 BpmnFactory 注入） */
  private final ScriptEngine scriptEngine;

  /**
   * 构造仅做结构校验的校验器。
   *
   * @param maxCollectedResults 校验结果输出的最大条数
   */
  public BpmnValidator(final int maxCollectedResults) {
    this(maxCollectedResults, null);
  }

  /**
   * 构造带部署期表达式语法校验的校验器（ENG-P1-54）。
   *
   * @param maxCollectedResults 校验结果输出的最大条数
   * @param scriptEngine 可选表达式引擎
   */
  public BpmnValidator(final int maxCollectedResults, final ScriptEngine scriptEngine) {
    this.designTimeValidator = new ValidationVisitor(OrchengDesignTimeValidators.VALIDATORS);
    this.maxCollectedResults = maxCollectedResults;
    this.scriptEngine = scriptEngine;
  }

  /**
   * 校验 BPMN 模型实例。
   *
   * @param modelInstance 待校验的 BPMN 模型实例
   * @return 存在校验错误时返回格式化的结果文本，否则返回 null
   */
  public String validate(final BpmnModelInstance modelInstance) {
    designTimeValidator.reset();
    new ModelWalker(modelInstance).walk(designTimeValidator);

    final ValidationResults results = designTimeValidator.getValidationResult();
    if (results.hasErrors()) {
      final StringWriter writer = new StringWriter();
      new ModelValidationResultsImpl(results).write(writer, formatter, maxCollectedResults);
      return writer.toString();
    }
    if (scriptEngine != null) {
      final List<String> exprErrors = validateExpressions(modelInstance);
      if (!exprErrors.isEmpty()) {
        return String.join("\n", exprErrors);
      }
    }
    return null;
  }

  private List<String> validateExpressions(final BpmnModelInstance modelInstance) {
    final List<String> errors = new ArrayList<>();
    for (final SequenceFlow flow : modelInstance.getModelElementsByType(SequenceFlow.class)) {
      final ConditionExpression cond = flow.getConditionExpression();
      if (cond != null) {
        checkExpression(
            errors,
            "SequenceFlow[" + flow.getId() + "].conditionExpression",
            cond.getTextContent());
      }
    }
    for (final ConditionalEventDefinition cond :
        modelInstance.getModelElementsByType(ConditionalEventDefinition.class)) {
      if (cond.getCondition() != null) {
        checkExpression(errors, "ConditionalEvent.condition", cond.getCondition().getTextContent());
      }
    }
    for (final OrchengTaskDefinition def :
        modelInstance.getModelElementsByType(OrchengTaskDefinition.class)) {
      checkExpression(errors, "TaskDefinition.type", def.getType());
      checkExpression(errors, "TaskDefinition.retries", def.getRetries());
    }
    for (final OrchengCalledDecision dec :
        modelInstance.getModelElementsByType(OrchengCalledDecision.class)) {
      checkExpression(errors, "CalledDecision.decisionId", dec.getDecisionId());
    }
    for (final OrchengCalledElement elem :
        modelInstance.getModelElementsByType(OrchengCalledElement.class)) {
      checkExpression(errors, "CalledElement.processId", elem.getProcessId());
    }
    for (final OrchengAssignmentDefinition assign :
        modelInstance.getModelElementsByType(OrchengAssignmentDefinition.class)) {
      checkExpression(errors, "Assignment.assignee", assign.getAssignee());
      checkExpression(errors, "Assignment.candidateGroups", assign.getCandidateGroups());
      checkExpression(errors, "Assignment.candidateUsers", assign.getCandidateUsers());
    }
    for (final OrchengLoopCharacteristics loop :
        modelInstance.getModelElementsByType(OrchengLoopCharacteristics.class)) {
      checkExpression(errors, "LoopCharacteristics.inputCollection", loop.getCollection());
    }
    for (final MultiInstanceLoopCharacteristics mi :
        modelInstance.getModelElementsByType(MultiInstanceLoopCharacteristics.class)) {
      if (mi.getCompletionCondition() != null) {
        checkExpression(
            errors,
            "MultiInstance.completionCondition",
            mi.getCompletionCondition().getTextContent());
      }
    }
    return errors;
  }

  private void checkExpression(
      final List<String> errors, final String location, final String rawValue) {
    if (errors.size() >= maxCollectedResults || rawValue == null) {
      return;
    }
    final String trimmed = rawValue.trim();
    if (!trimmed.startsWith("=")) {
      return;
    }
    final String body = trimmed.substring(1).trim();
    if (body.isEmpty()) {
      errors.add(location + ": empty expression after '='");
      return;
    }
    final ScriptExpression parsed = scriptEngine.parse(trimmed);
    if (!parsed.isValid()) {
      errors.add(
          location + ": invalid expression '" + trimmed + "' - " + parsed.getFailureMessage());
    }
  }
}
