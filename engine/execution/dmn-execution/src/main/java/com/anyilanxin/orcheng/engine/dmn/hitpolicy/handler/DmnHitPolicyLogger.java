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

package com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.model.dmn.HitPolicy;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnHitPolicyException;
import java.util.List;
import java.util.Map;

public class DmnHitPolicyLogger {

  public DmnHitPolicyException uniqueHitPolicyOnlyAllowsSingleMatchingRule(
      final List<DmnEvaluatedDecisionRule> matchingRules) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03001",
            "Hit policy '{}' only allows a single rule to match. Actually match rules: '{}'.",
            HitPolicy.UNIQUE,
            matchingRules));
  }

  public DmnHitPolicyException anyHitPolicyRequiresThatAllOutputsAreEqual(
      final List<DmnEvaluatedDecisionRule> matchingRules) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03002",
            "Hit policy '{}' only allows multiple matching rules with equal output. Matching rules: '{}'.",
            HitPolicy.ANY,
            matchingRules));
  }

  public DmnHitPolicyException aggregationNotApplicableOnCompoundOutput(
      final BuiltinAggregator aggregator, final Map<String, DmnEvaluatedOutput> outputEntries) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03003",
            "Unable to execute aggregation '{}' on compound decision output '{}'. Only one output entry allowed.",
            aggregator,
            outputEntries));
  }

  public DmnHitPolicyException unableToConvertValuesToAggregatableTypes(
      final List<TypedValue> values, final Class<?>... targetClasses) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03004",
            "Unable to convert value '{}' to a support aggregatable type '{}'.",
            values,
            targetClasses));
  }

  public DmnHitPolicyException unsupportedHitPolicy(final HitPolicyType hitPolicy) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage("DMN-03005", "Hit policy '{}' is not supported.", hitPolicy));
  }

  public DmnHitPolicyException outputOrderRequiresOutputValues(final HitPolicyType hitPolicy) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03006",
            "Hit policy '{}' requires at least one output column with <outputValues> defined.",
            hitPolicy));
  }

  public DmnHitPolicyException valueNotInOutputValues(
      final HitPolicyType hitPolicy,
      final String outputName,
      final Object value,
      final List<String> allowedValues) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03007",
            "Hit policy '{}' output '{}' produced value '{}' which is not declared in outputValues '{}'.",
            hitPolicy,
            outputName,
            value,
            allowedValues));
  }

  public DmnHitPolicyException invalidNumericAggregationValue(
      final BuiltinAggregator aggregator, final Object value) {
    return new DmnHitPolicyException(
        DmnLogger.formatMessage(
            "DMN-03008",
            "Unable to execute aggregation '{}' on non-comparable numeric value '{}'.",
            aggregator,
            value));
  }
}
