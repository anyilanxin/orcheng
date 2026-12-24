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

package com.anyilanxin.orcheng.engine.dmn.hitpolicy;

import com.anyilanxin.orcheng.bpm.model.dmn.BuiltinAggregator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.decision.decisiontable.DmnDecisionTableImpl;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.ValueType;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import com.anyilanxin.orcheng.engine.dmn.DmnLogger;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnDecisionTableEvaluationEvent;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedDecisionRule;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.DmnEvaluatedOutput;
import com.anyilanxin.orcheng.engine.dmn.evaluation.event.impl.DmnDecisionTableEvaluationEventImpl;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.handler.DmnHitPolicyLogger;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public abstract class AbstractCollectNumberHitPolicyHandler implements DmnHitPolicyHandler {

  public static final DmnHitPolicyLogger LOG = DmnLogger.HIT_POLICY_LOGGER;

  private static final BigInteger INT_MIN = BigInteger.valueOf(Integer.MIN_VALUE);
  private static final BigInteger INT_MAX = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger LONG_MIN = BigInteger.valueOf(Long.MIN_VALUE);
  private static final BigInteger LONG_MAX = BigInteger.valueOf(Long.MAX_VALUE);

  protected abstract BuiltinAggregator getAggregator();

  @Override
  public DmnDecisionTableEvaluationEvent apply(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final String resultName = getResultName(decisionTableEvaluationEvent);
    final TypedValue resultValue = getResultValue(decisionTableEvaluationEvent);

    final DmnDecisionTableEvaluationEventImpl evaluationEvent =
        (DmnDecisionTableEvaluationEventImpl) decisionTableEvaluationEvent;
    evaluationEvent.setCollectResultName(resultName);
    evaluationEvent.setCollectResultValue(resultValue);

    return evaluationEvent;
  }

  protected String getResultName(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    for (final DmnEvaluatedDecisionRule matchingRule :
        decisionTableEvaluationEvent.getMatchingRules()) {
      final Map<String, DmnEvaluatedOutput> outputEntries = matchingRule.getOutputEntries();
      if (!outputEntries.isEmpty()) {
        return outputEntries.values().iterator().next().getOutputName();
      }
    }
    final DmnDecision decision = decisionTableEvaluationEvent.getDecision();
    if (decision != null && decision.isDecisionTable()) {
      final DmnDecisionTableImpl decisionTable = (DmnDecisionTableImpl) decision.getDecisionLogic();
      if (decisionTable.getOutputs().size() == 1) {
        return decisionTable.getOutputs().getFirst().getOutputName();
      }
    }
    return null;
  }

  protected TypedValue getResultValue(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final List<TypedValue> values = collectSingleValues(decisionTableEvaluationEvent);
    return aggregateValues(values);
  }

  protected List<TypedValue> collectSingleValues(
      final DmnDecisionTableEvaluationEvent decisionTableEvaluationEvent) {
    final List<TypedValue> values = new ArrayList<TypedValue>();
    for (final DmnEvaluatedDecisionRule matchingRule :
        decisionTableEvaluationEvent.getMatchingRules()) {
      final Map<String, DmnEvaluatedOutput> outputEntries = matchingRule.getOutputEntries();
      if (outputEntries.size() > 1) {
        throw LOG.aggregationNotApplicableOnCompoundOutput(getAggregator(), outputEntries);
      } else if (outputEntries.size() == 1) {
        final TypedValue typedValue = outputEntries.values().iterator().next().getValue();
        values.add(typedValue);
      }
      // ignore empty output entries
    }
    return values;
  }

  protected TypedValue aggregateValues(final List<TypedValue> values) {
    if (!values.isEmpty()) {
      return aggregateNumberValues(values);
    } else {
      // return null if no values to aggregate
      return null;
    }
  }

  /** 单趟解析与数值拓宽（INT -> LONG -> BIG_DECIMAL -> DOUBLE），无异常控制流，支持 untyped/number/null。 */
  protected TypedValue aggregateNumberValues(final List<TypedValue> values) {
    final List<Object> numbers = new ArrayList<>(values.size());
    NumericTier tier = null;

    for (final TypedValue typedValue : values) {
      if (typedValue == null
          || typedValue.getValue() == null
          || ValueType.NULL.equals(typedValue.getType())) {
        continue;
      }
      final ValueType type = typedValue.getType();
      final Object raw = typedValue.getValue();
      final Object normalized;
      final NumericTier currentTier;

      if (ValueType.INTEGER.equals(type)) {
        normalized = (Integer) raw;
        currentTier = NumericTier.INTEGER;
      } else if (ValueType.LONG.equals(type)) {
        normalized = (Long) raw;
        currentTier = NumericTier.LONG;
      } else if (ValueType.DOUBLE.equals(type)) {
        normalized = (Double) raw;
        currentTier = NumericTier.DOUBLE;
      } else if (type == null || ValueType.OBJECT.equals(type)) {
        final ClassifiedNumber classified = classifyUntypedValue(raw, values);
        normalized = classified.number();
        currentTier = classified.tier();
      } else {
        throw LOG.unableToConvertValuesToAggregatableTypes(
            values, Integer.class, Long.class, Double.class);
      }

      numbers.add(normalized);
      tier = widen(tier, currentTier);
    }

    if (numbers.isEmpty() || tier == null) {
      return null;
    }

    return switch (tier) {
      case INTEGER -> {
        final List<Integer> intValues = new ArrayList<>(numbers.size());
        for (final Object n : numbers) {
          intValues.add((Integer) n);
        }
        yield aggregateIntegerTypedValues(intValues);
      }
      case LONG -> {
        final List<Long> longValues = new ArrayList<>(numbers.size());
        for (final Object n : numbers) {
          longValues.add(((Number) n).longValue());
        }
        yield aggregateLongTypedValues(longValues);
      }
      case BIG_DECIMAL -> {
        final List<BigDecimal> decimalValues = new ArrayList<>(numbers.size());
        for (final Object n : numbers) {
          decimalValues.add(toBigDecimal((Number) n));
        }
        yield aggregateBigDecimalTypedValues(decimalValues);
      }
      case DOUBLE -> {
        final List<Double> doubleValues = new ArrayList<>(numbers.size());
        for (final Object n : numbers) {
          doubleValues.add(((Number) n).doubleValue());
        }
        yield aggregateDoubleTypedValues(doubleValues);
      }
    };
  }

  protected TypedValue aggregateIntegerTypedValues(final List<Integer> intValues) {
    return Variables.integerValue(aggregateIntegerValues(intValues));
  }

  protected TypedValue aggregateLongTypedValues(final List<Long> longValues) {
    return Variables.longValue(aggregateLongValues(longValues));
  }

  protected TypedValue aggregateBigDecimalTypedValues(final List<BigDecimal> decimalValues) {
    final List<Double> doubleValues = new ArrayList<>(decimalValues.size());
    for (final BigDecimal bd : decimalValues) {
      doubleValues.add(bd.doubleValue());
    }
    return Variables.doubleValue(aggregateDoubleValues(doubleValues));
  }

  protected TypedValue aggregateDoubleTypedValues(final List<Double> doubleValues) {
    return Variables.doubleValue(aggregateDoubleValues(doubleValues));
  }

  protected abstract Integer aggregateIntegerValues(List<Integer> intValues);

  protected abstract Long aggregateLongValues(List<Long> longValues);

  protected abstract Double aggregateDoubleValues(List<Double> doubleValues);

  private ClassifiedNumber classifyUntypedValue(final Object raw, final List<TypedValue> values) {
    if (raw instanceof final Integer i) {
      return new ClassifiedNumber(i, NumericTier.INTEGER);
    }
    if (raw instanceof final Short s) {
      return new ClassifiedNumber(s.intValue(), NumericTier.INTEGER);
    }
    if (raw instanceof final Byte b) {
      return new ClassifiedNumber(b.intValue(), NumericTier.INTEGER);
    }
    if (raw instanceof final Long l) {
      return new ClassifiedNumber(l, NumericTier.LONG);
    }
    if (raw instanceof final BigInteger bi) {
      return classifyBigInteger(bi);
    }
    if (raw instanceof final BigDecimal bd) {
      return classifyBigDecimal(bd);
    }
    if (raw instanceof final Double d) {
      return new ClassifiedNumber(d, NumericTier.DOUBLE);
    }
    if (raw instanceof final Float f) {
      return new ClassifiedNumber(f.doubleValue(), NumericTier.DOUBLE);
    }
    if (raw instanceof final String text) {
      final String trimmed = text.trim();
      if (!trimmed.isEmpty()) {
        try {
          return classifyBigDecimal(new BigDecimal(trimmed));
        } catch (final NumberFormatException e) {
          throw LOG.unableToConvertValuesToAggregatableTypes(
              values, Integer.class, Long.class, Double.class);
        }
      }
    }
    throw LOG.unableToConvertValuesToAggregatableTypes(
        values, Integer.class, Long.class, Double.class);
  }

  private static ClassifiedNumber classifyBigInteger(final BigInteger value) {
    if (value.compareTo(INT_MIN) >= 0 && value.compareTo(INT_MAX) <= 0) {
      return new ClassifiedNumber(value.intValueExact(), NumericTier.INTEGER);
    }
    if (value.compareTo(LONG_MIN) >= 0 && value.compareTo(LONG_MAX) <= 0) {
      return new ClassifiedNumber(value.longValueExact(), NumericTier.LONG);
    }
    return new ClassifiedNumber(new BigDecimal(value), NumericTier.BIG_DECIMAL);
  }

  private static ClassifiedNumber classifyBigDecimal(final BigDecimal value) {
    final BigDecimal normalized = value.stripTrailingZeros();
    if (normalized.scale() <= 0) {
      return classifyBigInteger(normalized.toBigIntegerExact());
    }
    return new ClassifiedNumber(normalized, NumericTier.BIG_DECIMAL);
  }

  private static BigDecimal toBigDecimal(final Number number) {
    if (number instanceof final BigDecimal bd) {
      return bd;
    }
    if (number instanceof final BigInteger bi) {
      return new BigDecimal(bi);
    }
    if (number instanceof Double || number instanceof Float) {
      return BigDecimal.valueOf(number.doubleValue());
    }
    return BigDecimal.valueOf(number.longValue());
  }

  private static NumericTier widen(final NumericTier current, final NumericTier next) {
    if (current == null) {
      return next;
    }
    return next.ordinal() > current.ordinal() ? next : current;
  }

  private enum NumericTier {
    INTEGER,
    LONG,
    BIG_DECIMAL,
    DOUBLE
  }

  private record ClassifiedNumber(Object number, NumericTier tier) {}
}
