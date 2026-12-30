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
import com.anyilanxin.orcheng.bpm.parse.dmn.element.HitPolicyType;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.TypedValue;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.AbstractNumericCollectHitPolicyHandler;
import java.math.BigDecimal;
import java.util.List;

public class CollectSumHitPolicyHandler extends AbstractNumericCollectHitPolicyHandler {

  @Override
  public HitPolicyType getHitPolicy() {
    return HitPolicyType.COLLECT_SUM;
  }

  @Override
  protected BuiltinAggregator getAggregator() {
    return BuiltinAggregator.SUM;
  }

  @Override
  protected TypedValue aggregateIntegerTypedValues(final List<Integer> intValues) {
    int sum = 0;
    for (int i = 0; i < intValues.size(); i++) {
      final Integer intValue = intValues.get(i);
      if (intValue == null) {
        continue;
      }
      try {
        sum = Math.addExact(sum, intValue);
      } catch (final ArithmeticException e) {
        long longSum = (long) sum + intValue;
        for (int j = i + 1; j < intValues.size(); j++) {
          final Integer next = intValues.get(j);
          if (next == null) {
            continue;
          }
          try {
            longSum = Math.addExact(longSum, next);
          } catch (final ArithmeticException ex) {
            BigDecimal bdSum = BigDecimal.valueOf(longSum).add(BigDecimal.valueOf(next));
            for (int k = j + 1; k < intValues.size(); k++) {
              final Integer tail = intValues.get(k);
              if (tail != null) {
                bdSum = bdSum.add(BigDecimal.valueOf(tail));
              }
            }
            return Variables.untypedValue(bdSum);
          }
        }
        return Variables.longValue(longSum);
      }
    }
    return Variables.integerValue(sum);
  }

  @Override
  protected TypedValue aggregateLongTypedValues(final List<Long> longValues) {
    long sum = 0L;
    for (int i = 0; i < longValues.size(); i++) {
      final Long longValue = longValues.get(i);
      if (longValue == null) {
        continue;
      }
      try {
        sum = Math.addExact(sum, longValue);
      } catch (final ArithmeticException e) {
        BigDecimal bdSum = BigDecimal.valueOf(sum).add(BigDecimal.valueOf(longValue));
        for (int j = i + 1; j < longValues.size(); j++) {
          final Long next = longValues.get(j);
          if (next != null) {
            bdSum = bdSum.add(BigDecimal.valueOf(next));
          }
        }
        return Variables.untypedValue(bdSum);
      }
    }
    return Variables.longValue(sum);
  }

  @Override
  protected TypedValue aggregateBigDecimalTypedValues(final List<BigDecimal> decimalValues) {
    BigDecimal sum = BigDecimal.ZERO;
    for (final BigDecimal value : decimalValues) {
      if (value != null) {
        sum = sum.add(value);
      }
    }
    return Variables.untypedValue(sum.stripTrailingZeros());
  }

  @Override
  protected Integer aggregateIntegerValues(final List<Integer> intValues) {
    int sum = 0;
    for (final Integer intValue : intValues) {
      if (intValue != null) {
        sum = Math.addExact(sum, intValue);
      }
    }
    return sum;
  }

  @Override
  protected Long aggregateLongValues(final List<Long> longValues) {
    long sum = 0L;
    for (final Long longValue : longValues) {
      if (longValue != null) {
        sum = Math.addExact(sum, longValue);
      }
    }
    return sum;
  }

  @Override
  protected Double aggregateDoubleValues(final List<Double> doubleValues) {
    boolean allFinite = true;
    for (final Double doubleValue : doubleValues) {
      if (doubleValue != null && !Double.isFinite(doubleValue)) {
        allFinite = false;
        break;
      }
    }
    if (allFinite) {
      BigDecimal sum = BigDecimal.ZERO;
      for (final Double doubleValue : doubleValues) {
        if (doubleValue != null) {
          sum = sum.add(BigDecimal.valueOf(doubleValue));
        }
      }
      return sum.doubleValue();
    }
    double sum = 0.0;
    for (final Double doubleValue : doubleValues) {
      if (doubleValue != null) {
        sum += doubleValue;
      }
    }
    return sum;
  }

  @Override
  public String toString() {
    return "CollectSumHitPolicyHandler{}";
  }
}
