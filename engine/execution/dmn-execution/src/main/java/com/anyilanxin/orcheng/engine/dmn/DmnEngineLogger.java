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
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.DmnDecisionLogic;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnDecisionResultException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEngineException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnTransformException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DmnEngineLogger {

  private static final Logger LOG = LoggerFactory.getLogger(DmnEngineLogger.class);

  public DmnEvaluationException unableToEvaluateExpression(
      final String expression, final String expressionLanguage, final Throwable cause) {
    return new DmnEvaluationException(
        DmnLogger.formatMessage(
            "DMN-01002",
            "Unable to evaluate expression for language '{}': '{}'",
            expressionLanguage,
            expression),
        cause);
  }

  public DmnEvaluationException noScriptEngineFoundForLanguage(final String expressionLanguage) {
    return new DmnEvaluationException(
        DmnLogger.formatMessage(
            "DMN-01003",
            "Unable to find script engine for expression language '{}'.",
            expressionLanguage));
  }

  public DmnEngineException decisionTypeNotSupported(final DmnDecision decision) {
    return new DmnEngineException(
        DmnLogger.formatMessage(
            "DMN-01004", "Decision type '{}' not supported by DMN engine.", decision.getClass()));
  }

  public DmnEngineException invalidValueForTypeDefinition(
      final String typeName, final Object value) {
    return new DmnEngineException(
        DmnLogger.formatMessage(
            "DMN-01005", "Invalid value '{}' for clause with type '{}'.", value, typeName));
  }

  public void unsupportedTypeDefinitionForClause(final String typeName) {
    LOG.warn(
        "DMN-01006 Unsupported type '{}' for clause. Values of this clause will not transform into another type.",
        typeName);
  }

  public DmnTransformException unableToFindAnyDecisionTable() {
    return new DmnTransformException(
        DmnLogger.formatMessage("DMN-01009", "Unable to find any decision table in model."));
  }

  public DmnDecisionResultException decisionOutputHasMoreThanOneValue(
      final DmnDecisionResultEntries result) {
    return new DmnDecisionResultException(
        DmnLogger.formatMessage(
            "DMN-01010",
            "Unable to get single decision result entry as it has more than one entry '{}'",
            result));
  }

  public DmnDecisionResultException decisionResultHasMoreThanOneOutput(
      final DmnDecisionResult decisionResult) {
    return new DmnDecisionResultException(
        DmnLogger.formatMessage(
            "DMN-01011",
            "Unable to get single decision result as it has more than one result '{}'",
            decisionResult));
  }

  public DmnEngineException decisionLogicTypeNotSupported(final DmnDecisionLogic decisionLogic) {
    return new DmnEngineException(
        DmnLogger.formatMessage(
            "DMN-01012",
            "Decision logic type '{}' not supported by DMN engine.",
            decisionLogic.getClass()));
  }

  public DmnEngineException decisionIsNotADecisionTable(final DmnDecision decision) {
    return new DmnEngineException(
        DmnLogger.formatMessage(
            "DMN-01013", "The decision '{}' is not implemented as decision table.", decision));
  }
}
